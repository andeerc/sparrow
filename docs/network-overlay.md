# Especificação de Arquitetura e Engenharia: Rede Overlay Multi-Host (WireGuard)

> **Status:** há um provisionador manual experimental e integração opt-in no daemon. Com `advertise_endpoint` configurado, o daemon publica a chave pública e endpoint pelo Raft e reconcilia peers conhecidos da membership em intervalos de 5 s. Bootstrap ainda aceita peers estáticos. Não houve execução do túnel nem teste de tráfego entre hosts; rootful, SNAT e DNS seguem limitações. Esta especificação substitui o plano preliminar em [`docs/networking.md`](networking.md) e [`docs/roadmap.md`](roadmap.md).
> **Limite de validação:** testes locais cobrem geração de configuração e lógica de configuração/seleção de rede; não comprovam handshake ou conectividade entre hosts. Não declare o overlay pronto para produção até passar a validação em namespaces Linux e no testbed multi-host descritos abaixo.

---

## 1. Motivação e Objetivos

### Problema Atual
No Sparrow `v0.11.0`, contêineres executados em um mesmo servidor conseguem se comunicar por bridges locais do Podman, porém a comunicação entre contêineres alocados em **nós diferentes** depende hoje de duas alternativas limitadas:
1. Publicar portas no host (`ports: ["8080:80"]`), o que impede múltiplas réplicas no mesmo nó, expõe serviços internos na interface pública da máquina e força a aplicação a conhecer o IP público de cada servidor.
2. Rotear todo tráfego interno obrigatoriamente pelo reverse proxy HTTP (`:7445`), o que cobre apenas HTTP/WebSocket e não atende bancos de dados, filas, gRPC interno ou protocolos TCP/UDP arbitrários entre microsserviços.

### Objetivos Arquiteturais
- **Comunicação Leste-Oeste transparente:** Qualquer contêiner no nó `A` alcança diretamente o IP privado de um contêiner no nó `B` sem mapeamento de portas no host (`-p`).
- **Criptografia ponta a ponta por padrão:** Todo tráfego inter-nós trafega autenticado e criptografado no plano de dados (além do mTLS já existente no plano de controle Raft na porta `:7444`).
- **Meta de descoberta via Raft:** entrada de nós publica chave pública e endpoint no `StateStore`; o reconciliador filtra pela membership atual. Hoje cada nó precisa informar `advertise_endpoint`, e peers estáticos podem ser usados no bootstrap.
- **Compatibilidade com modelo daemonless e rootless:** Integrar com Podman e Netavark minimizando superfície privilegiada e evitando dependência de daemons externos pesados (Consul, flanneld, Docker daemon).

### Não-Objetivos desta Especificação (Fora de Escopo Imediato)
- Service discovery DNS interno (`*.svc.sparrow`) e load balancing L4 kernel (IPVS/eBPF) — previstos como camadas subsequentes sobre esta malha IP.
- Federação multi-região com BGP ou roteamento acima de ~50 nós.
- Multitenancy L2 com broadcast/ARP entre contêineres.

---

## 2. Topologia e Tecnologia

### 2.1 Comparativo Técnico: WireGuard vs VXLAN

| Critério | WireGuard (Escolhido) | VXLAN |
| :--- | :--- | :--- |
| Criptografia e autenticação nativas | ✓ (Noise, ChaCha20-Poly1305, Curve25519) | — (requer IPsec/XFRM externo) |
| Desempenho em espaço de kernel Linux | ✓ (módulo in-tree desde Linux 5.6) | ✓ |
| Traversal de NAT / VPS com firewall dinâmico | ✓ (`PersistentKeepalive = 25` em UDP) | — (multicast/VTEP estático ou daemon EVPN) |
| Anti-spoofing nativo por criptografia | ✓ (Cryptokey Routing em `AllowedIPs`) | — |
| Overhead de cabeçalho | ~60 bytes IPv4 / ~80 bytes IPv6 (L3 puro) | ~50 bytes base + IPsec adicional se criptografado |
| Independência de daemons SDN externos | ✓ (estado enxuto por peer) | — (exige controle FDB/ARP externo) |
| Escala típica sem hierarquia | Ideal até ~50 nós (`O(n²)` arestas, `O(n)` por nó) | Alta escala L2/L3 com control plane dedicado |

### Justificativa da Escolha
O público-alvo do Sparrow (clusters enxutos de 2 a 50 servidores em VPS, bare-metal ou homelab) prioriza **zero dependências externas**, **segurança padrão sem configuração de IPsec/IKEv2** e **baixo consumo de RAM/CPU**.  
O WireGuard entrega túnel L3 criptografado diretamente no kernel Linux com um único socket UDP por nó (`51820/udp`), elimina tráfego broadcast/ARP na WAN e permite que o próprio `StateStore` do Raft funcione como plano de controle de peers e `AllowedIPs`. Como o tráfego inter-nós ocorre exclusivamente por IP (`L3`), não há necessidade de emular Ethernet (`L2`) como faz o VXLAN.

### 2.2 Interface Virtual por Nó (`sparrow0`)

Cada nó participante do cluster instancia uma interface WireGuard dedicada chamada **`sparrow0`** (nome padronizado em vez do genérico `wg0` para não colidir com VPNs administrativas pré-existentes no host):

- **Porta de escuta padrão:** `51820/udp` (configurável em `cluster.overlay_port`).
- **MTU recomendada:** `1420` bytes (calculada para link Ethernet `1500` com overhead IPv4 + UDP + WireGuard; deve ser reduzida automaticamente caso a interface de uplink do host possua MTU menor, ex.: `mtu_host - 80`).
- **Topologia:** Full-mesh L3 entre todos os nós membros votantes/não-votantes ativos no Raft.

```mermaid
flowchart LR
    subgraph N1["Nó 1 (node_id = 1)"]
        C1["Contêiner Web<br/>10.42.1.10/24"] --> BR1["Bridge Netavark<br/>10.42.1.1/24"]
        BR1 --> RT1["Kernel Routing Table"]
        RT1 --> WG1["Interface sparrow0<br/>10.42.0.1/32 · :51820/udp"]
    end

    subgraph N2["Nó 2 (node_id = 2)"]
        WG2["Interface sparrow0<br/>10.42.0.2/32 · :51820/udp"] --> RT2["Kernel Routing Table"]
        RT2 --> BR2["Bridge Netavark<br/>10.42.2.1/24"]
        BR2 --> C2["Contêiner Postgres<br/>10.42.2.15/24"]
    end

    WG1 <== "Túnel WireGuard Criptografado (ChaCha20-Poly1305)" ==> WG2
```

---

## 3. Endereçamento e Roteamento

### 3.1 Plano de Endereçamento CIDR Privado

Todo o cluster utiliza o superbloco privado RFC 1918 **`10.42.0.0/16`**, escolhido para evitar conflito com a rede padrão local do Podman (`10.88.0.0/16`) e redes Docker tradicionais (`172.17.0.0/16`).

| Faixa CIDR | Uso | Regra de Alocação |
| :--- | :--- | :--- |
| `10.42.0.0/24` | Endereços de enlace da interface `sparrow0` (host-to-host) | Nó `node_id` recebe `10.42.0.<node_id>/32` |
| `10.42.<node_id>.0/24` | Sub-rede privada exclusiva dos contêineres do nó `node_id` | `.1` = gateway da bridge local; `.2`–`.254` = até 253 contêineres/nó |

**Importante sobre a máscara em `sparrow0`:** A interface `sparrow0` recebe máscara `/32` (ou rotas explícitas `/24` por peer remoto), **nunca** `/16`. Caso `sparrow0` recebesse `10.42.0.1/16`, o kernel trataria toda a rede `10.42.0.0/16` como *on-link* na interface WireGuard, causando conflito com a sub-rede local `10.42.<local_id>.0/24` ligada à bridge Netavark.

**Limite de `node_id`:** O modelo `10.42.<node_id>.0/24` suporta `node_id` no intervalo **`1..=254`** (suficiente para o limite prático de malha WireGuard full-mesh no Sparrow). Caso o cluster reutilize ou ultrapasse `node_id = 254` após múltiplas rotações de nós, o alocador no Leader deve mapear `overlay_octet: u8` sequencial livre (`1..=254`) persistido no `StateStore` em vez de depender apenas do inteiro bruto de `NodeId`.

### 3.2 Tabela de Rotas do Kernel e `AllowedIPs`

Para um nó local com `node_id = 1` comunicando-se com o nó remoto `node_id = 2`:

1. **Configuração WireGuard (`sparrow0`) no Nó 1:**
   ```ini
   [Interface]
   PrivateKey = <chave-privada-local-em-0600>
   ListenPort = 51820

   [Peer]
   # Nó 2
   PublicKey = <wg_public_key_node_2>
   Endpoint = <endpoint_ip_node_2>:51820
   AllowedIPs = 10.42.0.2/32, 10.42.2.0/24
   PersistentKeepalive = 25
   ```

2. **Rotas no Kernel do Nó 1:**
   ```text
   10.42.0.1/32   dev sparrow0        proto kernel scope host
   10.42.1.0/24   dev netavark-sp0    proto kernel scope link src 10.42.1.1
   10.42.0.2/32   dev sparrow0        proto static
   10.42.2.0/24   dev sparrow0        proto static
   ```

3. **Encaminhamento e Firewall no Kernel:**
   - `net.ipv4.ip_forward = 1` habilitado no host.
   - Regras na tabela `nftables` dedicada (`table inet sparrow_overlay`) permitindo encaminhamento (`forward`) bidirecional entre a bridge Netavark (`10.42.<local_id>.0/24`) e `sparrow0` (`10.42.0.0/16`), garantindo **ausência de SNAT/MASQUERADE** quando origem e destino pertencem a `10.42.0.0/16` (preservando o IP real do contêiner de origem para logs, ACLs e políticas).

### 3.3 Fluxo de um Pacote Inter-Nós

```mermaid
sequenceDiagram
    participant C1 as Contêiner A (10.42.1.10)
    participant BR1 as Bridge Local Nó 1 (10.42.1.1)
    participant WG1 as sparrow0 Nó 1
    participant WG2 as sparrow0 Nó 2
    participant BR2 as Bridge Local Nó 2 (10.42.2.1)
    participant C2 as Contêiner B (10.42.2.15)

    C1->>BR1: TCP SYN src=10.42.1.10 dst=10.42.2.15:5432
    BR1->>WG1: Kernel consulta rota: 10.42.2.0/24 -> dev sparrow0
    WG1->>WG2: Cifra pacote e envia via UDP :51820 (peer key Nó 2)
    WG2->>BR2: Decifra, valida AllowedIPs (src em 10.42.1.0/24), roteia para 10.42.2.0/24
    BR2->>C2: Entrega TCP SYN preservando src=10.42.1.10
```

---

## 4. Descoberta e Troca de Chaves via Raft

O Sparrow já mantém consenso forte via OpenRaft (`crates/raft`) com comunicação mTLS na porta `:7444` e persistência em SQLite (`StateStore` em `crates/core/src/state.rs`). A descoberta de peers WireGuard aproveita integralmente esse canal autenticado sem exigir servidor de descoberta separado.

### 4.1 Geração de Chaves no Bootstrap do Nó

1. Durante `sparrow cluster init` (Leader) ou `sparrow cluster join` (Worker), o nó verifica se existe chave privada em `<data_dir>/wireguard/private.key`.
2. Se ausente, gera um par X25519 (32 bytes) localmente, persiste a chave privada em `<data_dir>/wireguard/private.key` com permissão estrita `0600` e deriva a chave pública correspondente (`wg_public_key`, Base64 de 44 caracteres).
3. **Invariante de segurança:** A chave privada **nunca** sai do nó local, **nunca** é incluída em join tokens `SPARJOIN` e **nunca** é enviada ao log Raft. Apenas a chave pública e o endpoint UDP são replicados.

### 4.2 Registro no `StateStore` Raft (`NodeMetadata`)

A integração atual mantém metadados públicos de overlay por nó (`OverlayPeer`) na tabela SQLite `overlay_peers`, por meio das operações Raft `OP_UPSERT_OVERLAY_PEER`, `OP_DELETE_OVERLAY_PEER` e `OP_RESTORE_OVERLAY_PEER` em `crates/api/src/applier.rs`. O campo contém somente `node_id`, chave pública e endpoint:

```rust
pub struct NodeOverlayMetadata {
    pub node_id: u64,            // NodeId(u64) do OpenRaft
    pub overlay_octet: u8,       // Octeto único [1..=254] para 10.42.<octet>.0/24
    pub wg_public_key: String,   // Chave pública Curve25519 em Base64
    pub wg_endpoint: String,     // "<public_ip_or_host>:51820"
    pub wg_tunnel_ip: String,    // "10.42.0.<octet>"
    pub pod_cidr: String,        // "10.42.<octet>.0/24"
    pub updated_at: i64,         // Epoch em segundos
}
```

**Schema SQLite proposto no `StateStore` (`crates/core/src/state.rs`):**

```sql
CREATE TABLE IF NOT EXISTS node_overlay_peers (
    node_id        INTEGER PRIMARY KEY,
    overlay_octet  INTEGER NOT NULL UNIQUE,
    wg_public_key  TEXT NOT NULL,
    wg_endpoint    TEXT NOT NULL,
    wg_tunnel_ip   TEXT NOT NULL,
    pod_cidr       TEXT NOT NULL,
    updated_at     INTEGER NOT NULL
);
```

Os registros são enviados como entradas de estado via Raft e aplicados localmente pelo applier. O listener mTLS deriva a identidade do CN `node-<id>` do certificado do cliente: atualização de metadados só aceita o próprio `node_id`, enquanto revogação e restauração exigem o certificado do líder atual. A revogação grava tombstone replicado; peers de bootstrap e anúncios atrasados não o removem. Apenas o líder pode restaurar explicitamente um peer membro via `POST /raft/overlay_peer/{node_id}/restore` com o payload do peer. O applier mantém journal durável de comandos comprometidos e cursor local; após lag/falha, repete em ordem operações idempotentes. O journal não é compactado nesta implementação.

### 4.3 Ciclo de Sincronização Automática de Peers

```mermaid
sequenceDiagram
    participant W as Worker (node_id=2)
    participant L as Raft Leader (node_id=1)
    participant SM as StateStore (SQLite Raft)
    participant REC as Network Reconciler (Todos os Nós)

    W->>W: Gera X25519 local (<data_dir>/wireguard/private.key)
    W->>L: sparrow cluster join (mTLS :7444)
    L->>SM: Commit membership + OP_UPSERT_NODE_OVERLAY(node_id=2)
    SM-->>L: Log aplicado e replicado para quórum
    L-->>REC: Notificação de mudança no StateStore
    W-->>REC: Notificação de mudança no StateStore
    REC->>REC: Diff incremental: adiciona peer + rota 10.42.2.0/24 em sparrow0
```

Regras do reconciliador de rede (seguindo o padrão já adotado por `sparrow_node::spawn_reconciler` em [`crates/node/src/lib.rs`](../crates/node/src/lib.rs)):
- **Entrada de nó (`join`):** após entrar na membership, o worker publica sua chave pública e `advertise_endpoint` ao leader por endpoint mTLS. O leader valida membership e registra `OP_UPSERT_OVERLAY_PEER`; o loop local dos membros consulta o estado e atualiza WireGuard/rotas via `wg setconf` e `ip route`, sem reiniciar deliberadamente a interface.
- **Atualização de endpoint/rotação de chave:** Caso o IP anunciado do nó mude ou sua chave seja rotacionada, o nó submete novo `OP_UPSERT_NODE_OVERLAY` ao Leader; os pares atualizam `Endpoint` e `PublicKey` em tempo real sem queda da interface.
- **Indisponibilidade temporária (`Unreachable`):** Quando um nó perde heartbeats temporariamente, **não** se remove seu peer da `sparrow0`; o `PersistentKeepalive = 25` permite retomada instantânea da conectividade quando a rede voltar.
- **Revogação administrativa de peer:** `DELETE /raft/overlay_peer/{node_id}` grava um tombstone via Raft; o loop remove o peer e suas rotas e verifica por `ip route show exact` que cada rota antiga sumiu. Se a exclusão falhar ou continuar visível, o ciclo falha e mantém o manifesto de rotas anterior para tentar novamente. `POST /raft/overlay_peer/{node_id}/restore` é reservado ao líder atual e exige que o peer continue membro.
- Essa operação revoga somente a conectividade WireGuard; não remove o nó da membership Raft nem revoga seu certificado mTLS. A remoção do cluster continua sendo uma operação separada.
- **Remoção de membro:** além da revogação explícita, o reconciliador filtra peer records pelos IDs conhecidos no Raft e remove peers/rotas fora da membership.

---

## 5. Integração com Podman Rootless / Netavark

O Sparrow executa contêineres com **Podman + Netavark** e prioriza operação **rootless** (`docs/security.md` e `docs/roadmap.md`). Porém, interfaces WireGuard no kernel (`sparrow0`) e criação de rotas no namespace de rede raiz do host exigem `CAP_NET_ADMIN` no *root network namespace*. Esta arquitetura concilia segurança rootless dos contêineres com conectividade L3 real entre hosts.

### 5.1 Rede Local Netavark Dedicada por Nó

Na inicialização da camada overlay, cada nó garante a existência da rede Podman/Netavark chamada `sparrow-overlay`:

```sh
podman network create \
  --driver bridge \
  --subnet 10.42.<overlay_octet>.0/24 \
  --gateway 10.42.<overlay_octet>.1 \
  --disable-dns=false \
  sparrow-overlay
```

Contêineres conectados a serviços multi-host recebem `--network sparrow-overlay` em [`PodmanRuntime::run_container`](../crates/podman/src/runtime.rs).

### 5.2 Estratégia de Privilégio Mínimo (Rootless Contêineres + Helper `CAP_NET_ADMIN`)

Existem duas barreiras técnicas conhecidas no Podman rootless puro:
1. Um processo sem privilégios não cria interfaces WireGuard (`sparrow0`) nem adiciona rotas na tabela principal do kernel do host.
2. Ferramentas user-space de rede rootless (`slirp4netns` no Podman 4 e `pasta` no Podman 5) aplicam **SNAT** na saída do user network namespace para o host, escondendo o IP `10.42.<id>.x` do contêiner e impedindo que outro host inicie conexões diretamente para o IP interno de um contêiner rootless sem mapeamento prévio.

Para manter os **contêineres 100% rootless** sem conceder root irrestrito ao daemon Sparrow:

| Componente | Contexto de Execução | Privilégio Exigido | Responsabilidade |
| :--- | :--- | :--- | :--- |
| Contêineres de workload | Podman Rootless (user namespace) | Nenhum (`no-new-privileges`) | Executar aplicações na rede `sparrow-overlay` |
| Daemon `sparrow` (API/Raft/Scheduler) | Usuário não-privilegiado (`sparrow`) | Nenhum privilégio de rede kernel | Consenso Raft, reconciliação e escrita do plano desejado |
| `sparrow-net-helper` (systemd socket/service) | Serviço mínimo isolado | Apenas `CAP_NET_ADMIN` + `CAP_NET_RAW` (`CapabilityBoundingSet`) | Gerenciar `sparrow0`, peers Netlink, rotas `10.42.0.0/16` e bypass de SNAT em `nftables` |

### 5.3 Fluxo no Modo Rootless (Podman 4 `slirp4netns` vs Podman 5 `pasta`) e Fallback

1. **Podman com bridge de host / Rootful `--userns=auto` (suporte L3 nativo imediato):**
   - A bridge Netavark reside no namespace do host (`cni`/`netavark`), logo cada contêiner ganha diretamente um IP `10.42.<octet>.x/24` roteável pelo kernel para `sparrow0` sem tradução user-space.
   - Regra `nftables` inserida pelo helper garante `return`/`accept` antes da regra padrão de `masquerade` do Netavark quando `ip daddr 10.42.0.0/16`.
2. **Podman 100% Rootless (`pasta` / `slirp4netns`):**
   - O `sparrow-net-helper` cria um par `veth` / interface de ponte roteada entre o host (`10.42.<octet>.1/24`) e o namespace de rede rootless do usuário `sparrow`, ou configura `pasta` com roteamento da sub-rede `10.42.<octet>.0/24` sem `--map-gw` SNAT para destinos `10.42.0.0/16`.
   - Dessa forma, os contêineres continuam isolados em *user namespaces* sem privilégios root, enquanto o encaminhamento entre a bridge rootless e `sparrow0` preserva a sub-rede real `10.42.<octet>.0/24`.
3. **Contingência explícita:** Caso o kernel do host ou versão legada de `slirp4netns` (Podman `< 4.4`) impeça roteamento direto sem SNAT no rootless, o `sparrow doctor` / bootstrap deve sinalizar a limitação claramente e orientar o uso do perfil rootful com `--userns=auto` ou upgrade para Podman 5 (`pasta`) + `sparrow-net-helper`.

---

## 6. Plano de Implementação em Fases e Matriz de Riscos

### 6.1 Fases de Entrega

#### Fase 1 — PoC Manual e Script de Rede (Validação Experimental)
- **Entregáveis:**
  - Provisionador manual `scripts/overlay-poc.sh` que recebe `<node_id>` e uma lista estática de peers (`ID@ENDPOINT@PUBLIC_KEY`), gera a chave privada localmente e sobe `sparrow0` (`10.42.0.<node_id>/32`), rotas `10.42.<peer>.0/24`, regras de encaminhamento em uma tabela `nftables` dedicada e a rede Podman `sparrow-overlay`. Ele ainda não implementa uma exceção confiável de SNAT para as regras do Netavark.
  - Validação empírica em dois servidores reais (ex.: `oracle1` x `oracle2`) testando comunicação contêiner-a-contêiner (HTTP, TCP PostgreSQL/Redis e UDP), queda/retorno de interface e impacto no Proxy HTTP (`:7445`).
- **Implementado neste clone (provisionador manual, experimental):** `scripts/overlay-poc.sh up` gera a chave local em `$SPARROW_DATA_DIR/wireguard/private.key` (modo `0600`), cria/valida a bridge rootful, grava a configuração WireGuard, cria tabela nftables dedicada e habilita `net.ipv4.ip_forward`. A ação `validate-endpoint` valida host/porta e usa `ipaddress.IPv6Address` do Python para IPv6 antes de qualquer alteração; `scripts/test-overlay-poc.sh` exercita entradas válidas e inválidas sem chamar comandos de rede. O `down` remove interface/tabela e mantém chave/rede.
- **Requisitos e limites do provisionador manual:** Linux com WireGuard no kernel, `wg`, `wg-quick`, `ip`, `nft`, `sysctl`, `jq`, Python 3 e Podman/Netavark rootful; exige root ou `CAP_NET_ADMIN`. UDP `51820` e encaminhamento entre peers precisam estar liberados nos firewalls/NAT. A PoC não oferece Podman rootless, bypass garantido de masquerade do Netavark ou DNS/service discovery.
- **Validação ainda pendente:** o provisionador e o teste unitário do gerador não foram executados contra interfaces WireGuard reais nem entre hosts. Os testes de ping/curl/iperf3/tcpdump, recuperação de túnel e tráfego contêiner-a-contêiner continuam como critério de saída da Fase 1, não como funcionalidade homologada.
- **Critério de saída:** Ping, curl e throughput `iperf3` funcionais entre contêineres de nós distintos com pacotes externos capturados por `tcpdump` exibindo apenas UDP `:51820` cifrado.

#### Fase 2 — Integração do daemon e reconciliação Raft
- **Implementado parcialmente neste clone:** `cluster.overlay.enabled` configura WireGuard, bridge Podman rootful, forwarding e regras nftables; `PodmanRuntime` conecta contêineres gerenciados à bridge. O daemon publica metadados públicos via Raft (a membership valida o nó) e um loop de 5 s reconcilia peers/rotas por `wg setconf`/`ip route`. `cluster.overlay.advertise_endpoint` é obrigatório quando o recurso está ativo; peers estáticos podem bootstrap. A chave privada permanece local em `<data_dir>/wireguard/private.key` (modo `0600`). O recurso não foi executado nem homologado em Linux nesta sessão.
- **Exemplo de configuração por nó:**
  ```yaml
  runtime:
    rootless: false
  cluster:
    overlay:
      enabled: true
      listen_port: 51820
      advertise_endpoint: "198.51.100.10:51820" # endpoint público deste nó
      peers:
        - node_id: 2
          public_key: "<chave-publica-base64-do-node-2>"
          endpoint: "node-2.example.net:51820"
  ```
- **Limites atuais da integração:** requer endpoint UDP anunciado, Linux, WireGuard tools, `nftables`, Podman/Netavark rootful e privilégio `CAP_NET_ADMIN`/root. Ainda não há DNS de serviço, teardown coordenado do túnel pelo daemon nem suporte rootless. A inicialização habilita `net.ipv4.ip_forward` em runtime e cria/usa a tabela `inet sparrow_overlay`, instalando chains `forward` e `postrouting` (`priority srcnat - 10` com `snat ip to ip saddr` para `oifname sparrow0 ip saddr 10.42.<node_id>.0/24 ip daddr 10.42.0.0/16`) para preservar o IP de origem real do contêiner sem masquerade do Netavark entre sub-redes overlay (o masquerade para destinos externos continua inalterado; o limite permanece para redes rootless `slirp4netns`/`pasta` e para regras `nft`/`iptables` externas com prioridade ainda menor que `srcnat - 10`). O reconciliador de rotas interpreta a saída separada por espaços de `wg show sparrow0 allowed-ips` e valida prefixos IPv4 em `10.42.0.0/16`. O journal de comandos é paginado e pode ser compactado após snapshot durável; o snapshot guarda a projeção materializada atual, incluindo tombstones, e tem limite de 64 MiB. O endpoint Raft de instalação aceita corpos de até 65 MiB para acomodar o envelope do snapshot. Se a projeção ultrapassar 64 MiB, a compactação falha sem apagar o journal, que pode voltar a crescer.
- **Ainda planejado:** substituição dos comandos `wg`/`ip` por API Netlink/Generic Netlink, integração de teardown e um helper com privilégio mínimo.
  - Nova crate `crates/network` (migrando a integração atual de [`crates/core/src/network.rs`](../crates/core/src/network.rs)):
    - Geração de chaves Curve25519 em Rust puro (`x25519-dalek` / `rand_core`) sem chamar `wg genkey`.
    - Programação da interface `sparrow0`, peers e rotas diretamente via Linux Netlink (`rtnetlink` + WireGuard Generic Netlink), eliminando dependência de `wg-quick`.
    - Reconciliador incremental ligado à membership e aos metadados públicos replicados pelo Raft.
  - Remoção dos registros órfãos da tabela `overlay_peers` ao remover formalmente um membro; operação explícita de remoção e estratégia de endpoint/NAT.
  - Isolamento opcional de privilégio via binário/serviço `sparrow-net-helper` (`CAP_NET_ADMIN` mínimo) e comandos CLI/API `sparrow network overlay status`.
- **Critério de saída:** Cluster de 2+ nós sobe overlay automaticamente após `cluster init` + `cluster join`, atualiza peers sem intervenção manual e passa na suíte automatizada.

### 6.2 Estratégia de Testes de Conectividade Entre Nós

1. **Testes Unitários (Workspace Rust, sem root):**
   - Alocação e reciclagem determinística de `overlay_octet` (`1..=254`) sem colisão.
   - Cálculo de diff incremental entre peers desejados no `StateStore` e peers atuais na interface (garantindo zero alterações quando idempotente).
   - Geração e validação de `AllowedIPs` (bloqueio a sobreposição `/16` ou CIDR inválido).
2. **Testes de Integração em Namespaces Linux (`ip netns`, CI Linux):**
   - Criação de dois network namespaces isolados (`ns-node1`, `ns-node2`) ligados por par `veth`, subindo duas interfaces WireGuard e bridges Netavark simuladas.
   - Verificação automática de handshake, roteamento L3 e bloqueio de pacotes spoofados fora do `AllowedIPs`.
3. **Testes End-to-End Multi-Host (Testbed Real):**
   - Conectividade L3 contêiner-a-contêiner (`node-1` -> `node-2`) sem portas publicadas no host.
   - Medição de MTU e throughput (`iperf3` / payload > 1500 bytes para validar ausência de black-hole de fragmentação).
   - Auditoria de criptografia: captura com `tcpdump -i eth0 udp port 51820` confirmando payload cifrado e ausência de tráfego em texto claro entre IPs de contêiner na rede física.
   - Teste de resiliência: entrada de novo worker (`cluster join`), reinício de um nó e remoção de membro com verificação de convergência dos peers e rotas em menos de 5 segundos após commit no Raft.

### 6.3 Matriz de Riscos e Mitigações

| Risco | Probabilidade | Impacto | Mitigação |
| :--- | :---: | :---: | :--- |
| NAT/Firewall de VPS bloqueia porta `51820/udp` | Alta | Alto | Documentar abertura obrigatória de `51820/udp`, tornar porta configurável em `cluster.overlay_port`, ativar `PersistentKeepalive = 25` e exibir falha de handshake no `sparrow_cluster_health` / diagnóstico. |
| Limitação de `slirp4netns` no Podman rootless antigo impedindo retorno de IP real | Média | Alto | Adotar helper com `CAP_NET_ADMIN` mínimo para rota L3 sem SNAT em `10.42.0.0/16` (Podman 5 `pasta`) e checagem automática em pré-voo orientando rootful `--userns=auto` como fallback. |
| Black-hole de pacotes por MTU (VPN/túnel sobre uplink PPPoE/VPS `< 1500`) | Média | Médio | Fixar MTU padrão `1420` (ou `uplink_mtu - 80` automático) e incluir teste de payload grande (`ping -M do -s 1392`) na validação E2E. |
| Colisão ou esgotamento de `node_id > 254` no 3º octeto | Baixa | Médio | Desacoplar `overlay_octet` (`1..=254`) do `NodeId(u64)` no Leader via tabela `node_overlay_peers`, reciclando octetos de nós permanentemente removidos. |
| Degradação da malha full-mesh (`O(n²)`) acima de 50 nós | Baixa | Médio | Manter topologia flat otimizada para o alvo de `2–50` nós; planejar nós relay/route-reflector ou EVPN/VXLAN somente se o roadmap expandir para clusters maiores. |

### 6.4 Proteção e compatibilidade do estado persistido

- Em Unix, diretórios de dados privados são percorridos componente a componente com descritores (`openat`/`mkdirat`, `O_NOFOLLOW`), verificando proprietário e evitando ancestrais graváveis por terceiros. Chaves, banco SQLite, WAL/SHM e snapshots são restringidos a `0600`; diretórios privados ficam em `0700`. Symlinks, tipos de arquivo inesperados, proprietários incompatíveis ou falhas de inspeção interrompem a inicialização. O banco e sidecars existentes são verificados antes de abrir SQLite.
- O snapshot versionado armazena uma projeção materializada (último estado efetivo de serviços, placements, segredos, rotas e tombstones de revogação), não todo o histórico de comandos. O replay do journal é paginado. O snapshot é limitado a 64 MiB e gravado por arquivo temporário restrito, `fsync` e rename; só depois a faixa coberta é removida do journal. Se a persistência falhar, o journal permanece intacto para retry.
- **Persistência e recuperação do log Raft:** `StoredRaftLog` persiste entradas (`raft_log_entries`), marcador de compactação (`last_purged_json`), índice/log_id comprometido (`committed_json` + `raft_committed`) e voto (`raft_hard_state`) em SQLite com `PRAGMA journal_mode=WAL` e `PRAGMA synchronous=FULL`, atualizando o cache em memória somente após commit transacional. `allow_log_reversion` permanece desabilitado. Na reabertura, o nó valida contiguidade, correspondência de índice e consistência com `committed`/`last_purged`, falhando fechado em caso de entrada corrompida, lacuna ou banco legado que contenha `raft_committed.log_index` sem entradas persistidas (evitando reiniciar com log vazio `[0..0)` e derrubar o líder).
- **Upgrade de snapshots e bancos Raft legados continua sem suporte geral:** o formato antigo de snapshot contém apenas índice e membership Raft, sem projeção nem tombstones, e bancos de log Raft gerados antes da persistência de `raft_log_entries` não possuem histórico de entradas em disco. A versão atual rejeita esses estados legados sem apagá-los. Artefatos separados de migração lógica standalone da v0.11 cobrem apenas o recorte standalone documentado e **não** habilitam upgrade geral de clusters Raft ou snapshots legados.
- Caso a projeção materializada exceda 64 MiB, a criação do snapshot falha sem compactar o journal. Isso preserva dados, mas pode fazer o journal crescer até intervenção; clusters nesse tamanho devem ser limitados e monitorados até existir política de capacidade/limite de estado.
- A validação local em namespaces/contêineres Linux isolados não substitui validação em WAN real (tráfego pela Internet/NAT residencial/NSG OCI até a Oracle2) nem testes rootless.
| Drift ou peers órfãos após falha abrupta do processo `sparrow` | Média | Baixo | Reconciliador idempotente baseado no `StateStore` limpa peers ausentes e rotas antigas no startup e a cada ciclo de sincronização. |
