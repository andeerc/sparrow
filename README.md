<div align="center">

# Sparrow

**Orquestrador de containers distribuído em Rust — simples como Docker Swarm, daemonless como Podman, nativo para agentes de IA.**

[![CI](https://github.com/andeerc/sparrow/actions/workflows/ci.yml/badge.svg)](https://github.com/andeerc/sparrow/actions/workflows/ci.yml)
[![Release](https://github.com/andeerc/sparrow/actions/workflows/release.yml/badge.svg)](https://github.com/andeerc/sparrow/actions/workflows/release.yml)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/Rust-2021-orange.svg?logo=rust)](Cargo.toml)

</div>

---

## Por que Sparrow?

Equipes que saem de um único servidor enfrentam um salto desproporcional: **Kubernetes** entrega controle fino à custa de dezenas de componentes, consumo alto de RAM e complexidade operacional contínua; **Docker Swarm** exige um daemon privilegiado e perdeu fôlego de evolução; **Nomad** adiciona camadas externas para descoberta e roteamento HTTP.

O **Sparrow** foi projetado para preencher esse espaço com **um único binário estático em Rust**:

- **Sem daemon central de runtime (Podman nativo):** executa containers em `linux/amd64` e `linux/arm64` via CLI/systemd e Podman rootless ou rootful, sem depender do `dockerd`.
- **Consenso embutido (Raft + SQLite):** o estado desejado do cluster, segredos cifrados em repouso e placements são replicados entre nós via Raft sobre **mTLS** (`:7444`), sem etcd ou Consul externos.
- **Reconciliação automática:** se um container cair ou um nó ficar indisponível, o scheduler recalcula placements e os workers reconciliam réplicas automaticamente.
- **Proxy HTTP dinâmico integrado (`:7445`):** roteia tráfego por hostname com base em labels (`sparrow.http.host`, `sparrow.http.port`) e balanceamento round-robin entre réplicas ativas.
- **Operação assistida por IA via MCP:** servidor **Model Context Protocol** nativo (`sparrow mcp`) com 23 tools, 4 resources e 2 prompts para diagnóstico e deploy seguro por agentes.

| Característica | Sparrow | Docker Swarm | Nomad |
| :--- | :--- | :--- | :--- |
| Binário único + zero dependências de control plane | Sim | Não (`dockerd`) | Parcial (requer Consul/proxy externo) |
| Runtime daemonless / rootless | Sim (Podman) | Não | Via driver |
| Consenso Raft com mTLS automático (`join-token`) | Sim | Sim | Sim |
| Reverse proxy HTTP embutido por labels | Sim (`:7445`) | Não nativo (routing mesh L4) | Requer Traefik/Consul/Fabio |
| Servidor MCP nativo para agentes de IA | Sim (`sparrow mcp`) | Não | Não |

---

## Arquitetura

```mermaid
flowchart TB
    CLI["CLI / Dashboard / API HTTP (:7443)"] --> API
    AI["Agente de IA (MCP :3000 / --stdio)"] --> MCP["sparrow mcp"]

    subgraph Leader["Nó Leader (Control Plane)"]
        API["Control Plane API (:7443)"]
        RaftL["Raft Leader (:7444 mTLS)"]
        Sched["Placement Scheduler"]
        ProxyL["HTTP Reverse Proxy (:7445)"]
        RecL["Local Reconciler"]
        PodL["Podman Runtime"]
        API --> RaftL
        MCP --> RaftL
        RaftL --> Sched
        RaftL --> ProxyL
        RaftL --> RecL --> PodL
    end

    subgraph Worker["Nó Worker (Cluster Member)"]
        RaftW["Raft Member (:7444 mTLS)"]
        ProxyW["HTTP Reverse Proxy (:7445)"]
        RecW["Local Reconciler"]
        PodW["Podman Runtime"]
        RaftW --> ProxyW
        RaftW --> RecW --> PodW
    end

    RaftL <-- "Raft RPC + Heartbeats (mTLS :7444)" --> RaftW
```

### Portas padrão

| Porta | Protocolo | Função |
| :--- | :--- | :--- |
| `7443` | HTTP | API REST de controle e Dashboard Web embutido |
| `7444` | TCP / mTLS | Consenso Raft e comunicação segura entre nós do cluster |
| `7445` | HTTP | Reverse proxy dinâmico para serviços com labels `sparrow.http.*` |
| `3000` | HTTP / SSE | Servidor MCP (`sparrow mcp`, configurável ou via `--stdio`) |

---

## Quickstart em 60 segundos

### 1. Instalar o Sparrow (Linux `amd64` ou `arm64`)

Pré-requisito nos nós: `podman` instalado (`sudo apt-get install -y podman` ou `sudo dnf install -y podman`).

```sh
curl -fsSL https://raw.githubusercontent.com/andeerc/sparrow/main/install.sh | sh
```

O instalador detecta a arquitetura (`x86_64`/`aarch64`), valida o checksum `SHA-256` da release e instala o binário em `/usr/local/bin/sparrow` (ou `~/.local/bin/sparrow` caso rode sem privilégios).

### 2. Iniciar o nó Leader

No primeiro servidor (`<LEADER_IP>` acessível pelos workers):

```sh
sparrow cluster init \
  --name prod \
  --listen 0.0.0.0:7443 \
  --advertise <LEADER_IP>:7444
```

### 3. Gerar token e conectar um Worker

No **Leader**, gere o token `SPARJOIN` para o próximo nó (com `node-id` único e endereço Raft do worker na porta `7444`):

```sh
sparrow cluster join-token --node-id 2 --addr <WORKER_IP>:7444
```

No **Worker**, execute o join usando o endereço Raft do Leader e o token emitido:

```sh
sparrow cluster join <LEADER_IP>:7444 \
  --listen <WORKER_IP>:7444 \
  --token <SPARJOIN_TOKEN>
```

Verifique os membros e o estado do quorum:

```sh
sparrow cluster status
sparrow cluster members
```

---

## Deploy declarativo (`sparrow.yml`) e Proxy HTTP

O Sparrow aceita manifestos no formato Compose (`sparrow stack deploy`) e configura automaticamente o roteamento HTTP na porta `7445` a partir das labels do serviço (`sparrow.http.host`, `sparrow.http.port`, `sparrow.http.balance` e `sparrow.http.preferred-node`).

Crie um arquivo `sparrow.yml`:

```yaml
services:
  web:
    image: docker.io/library/nginx:alpine
    deploy:
      replicas: 2
    labels:
      sparrow.http.host: app.exemplo.local
      sparrow.http.port: "80"
      sparrow.http.balance: least_workload

  api:
    image: ghcr.io/exemplo/api:latest
    deploy:
      replicas: 2
    environment:
      APP_ENV: production
    labels:
      sparrow.http.host: api.exemplo.local
      sparrow.http.port: "8080"
      sparrow.http.balance: round_robin
      sparrow.http.preferred-node: "1,node-2"
```

> Políticas de balanceamento disponíveis em `sparrow.http.balance`: `round_robin` (padrão) e `least_workload` (distribui para nós saudáveis com menos placements agendados). `sparrow.http.preferred-node` aceita uma lista ordenada de IDs, hostnames ou IPs de nós preferenciais com fallback automático para os demais nós saudáveis.

Faça o deploy da stack e acompanhe as réplicas:

```sh
sparrow stack deploy -c sparrow.yml minha-stack
sparrow stack ls
sparrow service list
```

Teste o roteamento pelo proxy integrado na porta `7445`:

```sh
curl -H "Host: app.exemplo.local" http://127.0.0.1:7445/
```

Para remover toda a stack quando não precisar mais:

```sh
sparrow stack rm minha-stack
```

---

## Integração nativa com IA (MCP Server)

O Sparrow expõe um servidor **Model Context Protocol (MCP)** compatível com Claude Code, Cursor, OpenCode e clientes JSON-RPC 2.0 via SSE ou `stdio`.

```sh
# Modo HTTP / SSE (padrão: 127.0.0.1:3000)
sparrow mcp --host 127.0.0.1 --port 3000

# Modo stdio (ideal para integração local em IDEs e agentes)
sparrow mcp --stdio
```

### Primitivas expostas para agentes

- **Diagnóstico e guias operacionais:**
  - `sparrow_get_guide` — procedimentos por tópico (`overview`, `architecture`, `stack_deploy`, `cluster_ops`, `monitoring`, `troubleshooting`, `manifest_syntax`)
  - `sparrow_cluster_health` — leader atual, nós saudáveis, réplicas desejadas e alertas de drift
  - `sparrow_inspect_placements` — alocação por nó e observações reais dos containers no Podman
  - `sparrow_service_logs` — leitura de logs por serviço e réplica
- **Gerenciamento de workloads, proxy e segredos:**
  - `list_services`, `get_service`, `list_nodes`, `scale_service`, `cluster_status`, `service_logs`, `service_ps`
  - `deploy_service`, `deploy_compose`, `remove_service`, `set_autoscale`, `remove_autoscale`
  - `get_secret`, `list_secrets`, `set_secret`, `delete_secret`
  - `proxy_add_route`, `proxy_remove_route`, `proxy_list_routes`
- **MCP Resources & Prompts:**
  - Resources: `sparrow://status`, `sparrow://logs/{service}`, `sparrow://guide`, `sparrow://guide/{topic}`
  - Prompts: `sparrow_incident_triage`, `sparrow_stack_deploy`

---

## Compilando a partir do código-fonte

Requer Rust toolchain (`edition 2021`) e `podman`:

```sh
git clone https://github.com/andeerc/sparrow.git
cd sparrow
cargo build --release --locked
./target/release/sparrow --help
```

Para validar os testes unitários do workspace:

```sh
cargo test --workspace
```

---

## Documentação

| Guia | Conteúdo |
| :--- | :--- |
| [Getting Started](docs/getting-started.md) | Instalação, bootstrap de cluster e primeiros serviços |
| [Architecture](docs/architecture.md) | Internals de Raft, reconciler, scheduler e runtime Podman |
| [State & Consensus](docs/state-and-consensus.md) | Replicação Raft, snapshots e persistência em SQLite |
| [Networking](docs/networking.md) | Redes de containers e topologia entre nós |
| [Reverse Proxy](docs/reverse-proxy.md) | Roteamento HTTP, labels `sparrow.http.*` e balanceamento |
| [CLI Usage](docs/cli-usage.md) | Referência completa de subcomandos da CLI |
| [MCP Server](docs/mcp-server.md) | Configuração e catálogo do servidor MCP |
| [Security](docs/security.md) | mTLS entre nós, join tokens e vault de segredos |
| [Monitoring](docs/monitoring.md) & [Alerts](docs/alerts.md) | Observabilidade, health checks e detecção de drift |
| [Auto-Scaling](docs/auto-scaling.md) | Regras de escala automática por serviço |
| [Swarm Migration](docs/swarm-migration.md) | Guia de migração a partir de Docker Swarm |
| [Roadmap](docs/roadmap.md) | Marcos planejados e evolução do projeto |

---

## Licença

Distribuído sob a licença **Apache License 2.0**. Consulte [LICENSE](LICENSE) para detalhes.
