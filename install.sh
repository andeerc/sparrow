#!/bin/sh
set -eu

REPO="${SPARROW_REPO:-andeerc/sparrow}"
VERSION="${SPARROW_VERSION:-}"
INSTALL_DIR="${SPARROW_INSTALL_DIR:-}"
TMPDIR=""

log() {
  printf '%s\n' "$*"
}

err() {
  printf 'Erro: %s\n' "$*" >&2
  exit 1
}

cleanup() {
  if [ -n "${TMPDIR}" ] && [ -d "${TMPDIR}" ]; then
    rm -rf "${TMPDIR}"
  fi
}

trap cleanup EXIT INT TERM

need_cmd() {
  command -v "$1" >/dev/null 2>&1
}

fetch_to_stdout() {
  url="$1"
  if need_cmd curl; then
    curl -fsSL -H "Accept: application/vnd.github+json" "${url}"
  elif need_cmd wget; then
    wget -qO- "${url}"
  else
    err "curl ou wget e necessario para baixar o Sparrow."
  fi
}

download_file() {
  url="$1"
  dest="$2"
  if need_cmd curl; then
    curl -fsSL "${url}" -o "${dest}"
  elif need_cmd wget; then
    wget -qO "${dest}" "${url}"
  else
    err "curl ou wget e necessario para baixar o Sparrow."
  fi
}

detect_os() {
  os="$(uname -s)"
  case "${os}" in
    Linux) printf 'linux' ;;
    *)
      err "Sistema operacional nao suportado: ${os}. O Sparrow requer Linux com Podman."
      ;;
  esac
}

detect_arch() {
  arch="$(uname -m)"
  case "${arch}" in
    x86_64|amd64) printf 'amd64' ;;
    aarch64|arm64) printf 'arm64' ;;
    *)
      err "Arquitetura nao suportada: ${arch}. Suportadas: x86_64 (amd64) e aarch64 (arm64)."
      ;;
  esac
}

resolve_version() {
  if [ -n "${VERSION}" ]; then
    case "${VERSION}" in
      v*) printf '%s' "${VERSION}" ;;
      *) printf 'v%s' "${VERSION}" ;;
    esac
    return 0
  fi

  api_url="https://api.github.com/repos/${REPO}/releases/latest"
  release_json="$(fetch_to_stdout "${api_url}")" || err "Falha ao consultar a release mais recente em ${api_url}."
  tag="$(printf '%s' "${release_json}" | tr -d '\n' | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p')"

  if [ -z "${tag}" ]; then
    err "Nao foi possivel determinar a tag da release mais recente no GitHub."
  fi
  printf '%s' "${tag}"
}

verify_checksum() {
  archive_path="$1"
  archive_name="$2"
  checksums_path="$3"

  expected="$(awk -v file="${archive_name}" '$2 == file || $2 == ("*" file) { print $1; exit }' "${checksums_path}")"
  if [ -z "${expected}" ]; then
    log "Aviso: entrada para ${archive_name} nao encontrada em checksums.txt; verificacao ignorada."
    return 0
  fi

  if need_cmd sha256sum; then
    actual="$(sha256sum "${archive_path}" | awk '{ print $1 }')"
  elif need_cmd shasum; then
    actual="$(shasum -a 256 "${archive_path}" | awk '{ print $1 }')"
  else
    log "Aviso: sha256sum/shasum indisponivel; verificacao de integridade ignorada."
    return 0
  fi

  if [ "${actual}" != "${expected}" ]; then
    err "Checksum SHA-256 invalido para ${archive_name} (esperado: ${expected}, obtido: ${actual})."
  fi
  log "Checksum SHA-256 verificado com sucesso."
}

choose_install_dir() {
  if [ -n "${INSTALL_DIR}" ]; then
    printf '%s' "${INSTALL_DIR}"
    return 0
  fi

  if [ "$(id -u)" -eq 0 ] || [ -w /usr/local/bin ]; then
    printf '/usr/local/bin'
    return 0
  fi

  if need_cmd sudo && sudo -n true 2>/dev/null; then
    printf '/usr/local/bin'
    return 0
  fi

  printf '%s/.local/bin' "${HOME}"
}

install_binary() {
  src="$1"
  dest_dir="$2"
  dest="${dest_dir}/sparrow"

  if [ "$(id -u)" -eq 0 ] || [ -w "${dest_dir}" ] 2>/dev/null; then
    mkdir -p "${dest_dir}"
    cp "${src}" "${dest}"
    chmod 0755 "${dest}"
    return 0
  fi

  if mkdir -p "${dest_dir}" 2>/dev/null && [ -w "${dest_dir}" ]; then
    cp "${src}" "${dest}"
    chmod 0755 "${dest}"
    return 0
  fi

  if need_cmd sudo; then
    sudo mkdir -p "${dest_dir}"
    sudo cp "${src}" "${dest}"
    sudo chmod 0755 "${dest}"
    return 0
  fi

  err "Sem permissao para escrever em ${dest_dir}. Defina SPARROW_INSTALL_DIR=\$HOME/.local/bin."
}

check_podman() {
  if need_cmd podman; then
    podman_ver="$(podman --version 2>/dev/null || printf 'podman instalado')"
    log "Runtime detectado: ${podman_ver}"
  else
    log ""
    log "Aviso: 'podman' nao foi encontrado no PATH."
    log "O Sparrow precisa do Podman para executar containers nos nos do cluster."
    log "Instale conforme a sua distribuicao:"
    log "  Ubuntu / Debian : sudo apt-get update && sudo apt-get install -y podman"
    log "  Fedora / RHEL   : sudo dnf install -y podman"
    log "  Arch Linux      : sudo pacman -S --noconfirm podman"
  fi
}

main() {
  need_cmd tar || err "tar e necessario para extrair o pacote do Sparrow."
  need_cmd mktemp || err "mktemp e necessario para arquivos temporarios."

  os="$(detect_os)"
  arch="$(detect_arch)"
  tag="$(resolve_version)"

  archive_name="sparrow-${tag}-${os}-${arch}.tar.gz"
  base_url="https://github.com/${REPO}/releases/download/${tag}"
  archive_url="${base_url}/${archive_name}"
  checksums_url="${base_url}/checksums.txt"

  TMPDIR="$(mktemp -d)"
  archive_path="${TMPDIR}/${archive_name}"
  checksums_path="${TMPDIR}/checksums.txt"

  log "Instalando Sparrow ${tag} (${os}/${arch})..."
  log "Baixando ${archive_url}..."
  download_file "${archive_url}" "${archive_path}" || err "Falha ao baixar ${archive_url}."

  if download_file "${checksums_url}" "${checksums_path}" 2>/dev/null; then
    verify_checksum "${archive_path}" "${archive_name}" "${checksums_path}"
  else
    log "Aviso: checksums.txt nao disponivel para ${tag}; prosseguindo sem verificacao SHA-256."
  fi

  tar -xzf "${archive_path}" -C "${TMPDIR}" sparrow || err "Falha ao extrair binario 'sparrow' de ${archive_name}."
  [ -f "${TMPDIR}/sparrow" ] || err "Binario 'sparrow' nao encontrado dentro do arquivo."

  target_dir="$(choose_install_dir)"
  install_binary "${TMPDIR}/sparrow" "${target_dir}"

  installed_bin="${target_dir}/sparrow"
  log ""
  log "Sparrow ${tag} instalado em: ${installed_bin}"
  if "${installed_bin}" --version >/dev/null 2>&1; then
    log "Versao ativa: $("${installed_bin}" --version)"
  fi

  case ":${PATH}:" in
    *":${target_dir}:"*) ;;
    *)
      log ""
      log "Adicione ${target_dir} ao seu PATH para executar 'sparrow' diretamente:"
      log "  export PATH=\"${target_dir}:\$PATH\""
      ;;
  esac

  check_podman

  log ""
  log "Proximos passos:"
  log "  sparrow --help"
  log "  sparrow cluster init --name meu-cluster --listen 0.0.0.0:7443 --advertise <IP_LEADER>:7444"
}

main "$@"
