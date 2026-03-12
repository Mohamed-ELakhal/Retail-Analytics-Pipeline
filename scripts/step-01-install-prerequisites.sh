#!/usr/bin/env bash
# step-01-install-prerequisites.sh — same as fraud-detection-pipeline
# Installs: docker, kubectl, helm, kind, curl, python3
set -euo pipefail

R='\033[0;31m'; G='\033[0;32m'; Y='\033[1;33m'; B='\033[0;34m'; NC='\033[0m'
log_info() { echo -e "${B}[INFO]${NC}  $*"; }
log_ok()   { echo -e "${G}[OK]${NC}    $*"; }
log_warn() { echo -e "${Y}[SKIP]${NC}  $*"; }
log_err()  { echo -e "${R}[ERR]${NC}   $*"; }

OS="$(uname -s)"

install_macos() {
    if ! command -v brew &>/dev/null; then
        /bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"
    fi
    for pkg in curl python3 docker kubectl helm kind; do
        command -v "$pkg" &>/dev/null && log_warn "$pkg already installed." || brew install "$pkg"
    done
}

install_linux_apt() {
    sudo apt-get update -qq
    for pkg in curl python3 python3-pip; do
        command -v "${pkg/3/}" &>/dev/null || sudo apt-get install -y "$pkg"
    done
    if ! command -v docker &>/dev/null; then
        curl -fsSL https://get.docker.com | sudo sh
        sudo usermod -aG docker "$USER"
    fi
    if ! command -v kubectl &>/dev/null; then
        K8S_VER=$(curl -sL https://dl.k8s.io/release/stable.txt)
        curl -sLO "https://dl.k8s.io/release/${K8S_VER}/bin/linux/amd64/kubectl"
        chmod +x kubectl && sudo mv kubectl /usr/local/bin/
    fi
    if ! command -v helm &>/dev/null; then
        curl -fsSL https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3 | bash
    fi
    if ! command -v kind &>/dev/null; then
        curl -sLo kind "https://kind.sigs.k8s.io/dl/v0.22.0/kind-linux-amd64"
        chmod +x kind && sudo mv kind /usr/local/bin/
    fi
}

case "$OS" in
    Darwin) install_macos ;;
    Linux)  install_linux_apt ;;
    *)      log_err "Unsupported OS: $OS"; exit 1 ;;
esac

for cmd in docker kubectl helm kind curl python3; do
    command -v "$cmd" &>/dev/null && log_ok "$cmd → $(command -v $cmd)" || { log_err "$cmd NOT found"; exit 1; }
done

docker info &>/dev/null || { log_err "Docker daemon not running"; exit 1; }
log_ok "All prerequisites ready."
