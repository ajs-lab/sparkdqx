#!/usr/bin/env bash
# =============================================================
# sparkdqx – macOS test environment setup
# =============================================================
# Requirements:
#   - Python 3.9, 3.10, or 3.11
#   - Java 11 JDK
#
# Usage:
#   Run from the repo root:
#     cd /path/to/sparkdqx
#     bash tests/env/setup_env_mac.sh
#
#   To run tests after setup:
#     source .venv/bin/activate
#     pytest
# =============================================================

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
VENV_DIR="${REPO_ROOT}/.venv"
MIN_PYTHON_MINOR=9   # minimum 3.x

# ANSI colours
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
RESET='\033[0m'

info()  { echo -e "${GREEN}       $*${RESET}"; }
warn()  { echo -e "${YELLOW}[WARN]  $*${RESET}"; }
error() { echo -e "${RED}[ERROR] $*${RESET}" >&2; exit 1; }

echo ""
echo "============================================================"
echo " sparkdqx - macOS Test Environment Setup"
echo "============================================================"
echo ""

# ------------------------------------------------------------
# STEP 1 — Locate Python 3.9+
# ------------------------------------------------------------
echo "[1/4] Checking Python..."

PYTHON_EXE=""
for candidate in python3.11 python3.10 python3.9 python3 python; do
    if command -v "$candidate" &>/dev/null; then
        VERSION=$("$candidate" --version 2>&1 | awk '{print $2}')
        MAJOR=$(echo "$VERSION" | cut -d. -f1)
        MINOR=$(echo "$VERSION" | cut -d. -f2)
        if [ "$MAJOR" -eq 3 ] && [ "$MINOR" -ge "$MIN_PYTHON_MINOR" ]; then
            PYTHON_EXE="$candidate"
            break
        fi
    fi
done

if [ -z "$PYTHON_EXE" ]; then
    echo ""
    error "Python 3.9+ not found.
       Install options:
         brew install python@3.11
         or download from https://www.python.org/downloads/"
fi

PYTHON_VERSION=$("$PYTHON_EXE" --version 2>&1 | awk '{print $2}')
info "Found Python $PYTHON_VERSION at: $(command -v "$PYTHON_EXE")"

# ------------------------------------------------------------
# STEP 2 — Check Java 11 (required by PySpark)
# ------------------------------------------------------------
echo ""
echo "[2/4] Checking Java..."

if ! command -v java &>/dev/null; then
    # Try Homebrew Java locations before giving up
    for brew_java in \
        "/opt/homebrew/opt/openjdk@11/bin/java" \
        "/usr/local/opt/openjdk@11/bin/java" \
        "/opt/homebrew/opt/openjdk/bin/java" \
        "/usr/local/opt/openjdk/bin/java"; do
        if [ -x "$brew_java" ]; then
            export PATH="$(dirname "$brew_java"):$PATH"
            break
        fi
    done
fi

if ! command -v java &>/dev/null; then
    echo ""
    warn "Java not found. PySpark requires Java 11."
    echo ""
    echo "       Install Java 11 via Homebrew:"
    echo "         brew install openjdk@11"
    echo "         sudo ln -sfn /opt/homebrew/opt/openjdk@11/libexec/openjdk.jdk \\"
    echo "              /Library/Java/JavaVirtualMachines/openjdk-11.jdk"
    echo ""
    echo "       Or download from: https://adoptium.net/temurin/releases/?version=11"
    echo ""
    error "Java 11 must be installed before continuing."
fi

JAVA_VERSION=$(java -version 2>&1 | head -1)
info "Found Java: $JAVA_VERSION"

# Set JAVA_HOME if not already set
if [ -z "${JAVA_HOME:-}" ]; then
    # Try /usr/libexec/java_home (macOS helper)
    if [ -x /usr/libexec/java_home ]; then
        export JAVA_HOME=$(/usr/libexec/java_home 2>/dev/null || true)
    fi
    # Fallback: derive from java binary
    if [ -z "${JAVA_HOME:-}" ]; then
        JAVA_BIN=$(command -v java)
        export JAVA_HOME=$(cd "$(dirname "$JAVA_BIN")/.." && pwd)
    fi
    info "JAVA_HOME set to: $JAVA_HOME"
else
    info "JAVA_HOME already set: $JAVA_HOME"
fi

# ------------------------------------------------------------
# STEP 3 — Create virtual environment and install dependencies
# ------------------------------------------------------------
echo ""
echo "[3/4] Setting up Python virtual environment..."

if [ -f "${VENV_DIR}/bin/python" ]; then
    info "Existing .venv found, skipping creation."
    info "To rebuild: rm -rf ${VENV_DIR} and re-run this script."
else
    info "Creating .venv at ${VENV_DIR}..."
    "$PYTHON_EXE" -m venv "$VENV_DIR"
fi

info "Upgrading pip..."
"${VENV_DIR}/bin/python" -m pip install --quiet --upgrade pip

info "Installing sparkdqx[dev] (pyspark, pytest, ruff, mypy, pre-commit)..."
"${VENV_DIR}/bin/python" -m pip install --quiet -e "${REPO_ROOT}[dev]"
info "Dependencies installed."

# ------------------------------------------------------------
# STEP 4 — Verify and write activation helper
# ------------------------------------------------------------
echo ""
echo "[4/4] Verifying environment..."

# Quick sanity check
"${VENV_DIR}/bin/python" -c "
import sparkdqx, pyspark
ver = getattr(sparkdqx, '__version__', 'ok')
print(f'sparkdqx {ver} | pyspark {pyspark.__version__}')
"

# Write an activation helper script
ACTIVATE_HELPER="${REPO_ROOT}/activate_test_env.sh"
cat > "$ACTIVATE_HELPER" <<HELPER
#!/usr/bin/env bash
# Auto-generated by tests/env/setup_env_mac.sh
# Source this file to activate the sparkdqx test environment.
#   source activate_test_env.sh

export JAVA_HOME="${JAVA_HOME:-}"
export PYSPARK_PYTHON="${VENV_DIR}/bin/python"
export PYSPARK_DRIVER_PYTHON="${VENV_DIR}/bin/python"
source "${VENV_DIR}/bin/activate"
echo ""
echo "sparkdqx test environment active. Run: pytest"
echo ""
HELPER
chmod +x "$ACTIVATE_HELPER"

echo ""
echo "============================================================"
echo " Setup complete!"
echo "============================================================"
echo ""
echo "  Activate the environment before running tests:"
echo ""
echo "    source activate_test_env.sh"
echo "    pytest"
echo ""
echo "  Or run tests directly:"
echo ""
echo "    export JAVA_HOME=\"${JAVA_HOME:-}\""
echo "    export PYSPARK_PYTHON=\"${VENV_DIR}/bin/python\""
echo "    source ${VENV_DIR}/bin/activate"
echo "    pytest tests/"
echo ""
echo "  Run with coverage:"
echo "    pytest tests/ --cov=sparkdqx --cov-report=term-missing"
echo ""
