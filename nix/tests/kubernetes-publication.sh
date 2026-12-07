#!/usr/bin/env bash
set -euo pipefail
umask 077

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$repo/backend"
matched_tests=(
    autoscaler_resumes_kubernetes_retirement_after_a_committed_delete_returns_http_500
    autoscaler_retires_unpublished_kubernetes_worker_after_a_committed_put_returns_http_500
)
if [[ $# == 0 ]]; then
    cargo test --locked -p gradient-autoscaler --test kubernetes --no-run
elif [[ $# != 2 || "$1" != /* || "$2" != /* || ! -x "$1" || ! -x "$2" ]]; then
    printf 'Usage: %s [ABSOLUTE_TEAM_WORKERS_TEST_BINARY ABSOLUTE_RESTART_PROBE]\n' "$0" >&2
    exit 1
else
    for matched_test in "${matched_tests[@]}"; do
        if [[ "$("$1" --ignored --exact "$matched_test" --list --format terse)" != "$matched_test: test" ]]; then
            printf 'Test binary does not contain %s\n' "$matched_test" >&2
            exit 1
        fi
    done
    if [[ "$(pg_ctl --version)" != *'PostgreSQL) 18.'* ]]; then
        printf 'Matched restart test requires PostgreSQL 18 on PATH\n' >&2
        exit 1
    fi
    : "${SSL_CERT_FILE:?Set SSL_CERT_FILE to a CA bundle}"
fi

scratch=$(mktemp -d /tmp/gradient-receipt.XXXXXXXX)
cluster="gradient-receipt-$(basename "$scratch" | sha256sum | cut -c1-12)"
controller="$cluster-controller"
workers="$cluster-workers"
account=gradient-autoscaler
unset CONTAINER_HOST CONTAINER_CONNECTION
export KIND_EXPERIMENTAL_PROVIDER=podman
export KUBECONFIG="$scratch/kubeconfig"
export NO_PROXY="127.0.0.1,localhost${NO_PROXY:+,$NO_PROXY}${no_proxy:+,$no_proxy}"
export no_proxy="$NO_PROXY"

cleanup() {
    status=$?
    teardown_failed=0
    if [[ -f "$scratch/pg-data/postmaster.pid" ]] &&
        ! pg_ctl -D "$scratch/pg-data" -m immediate -w stop; then
        teardown_failed=1
    fi
    if ! kind delete cluster --name "$cluster" --kubeconfig "$scratch/cleanup-kubeconfig"; then
        teardown_failed=1
    fi
    if (( teardown_failed )); then
        printf 'Fixture teardown failed for %s; kept %s\n' "$cluster" "$scratch" >&2
        exit 1
    fi
    rm -rf -- "$scratch"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

k() {
    kubectl --kubeconfig "$KUBECONFIG" --context "kind-$cluster" --request-timeout=15s "$@"
}

k_controller() {
    kubectl --kubeconfig "$scratch/controller-kubeconfig" --context "kind-$cluster" --request-timeout=15s "$@"
}

kind create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" \
    --image docker.io/kindest/node@sha256:3489c7674813ba5d8b1a9977baea8a6e553784dab7b84759d1014dbd78f7ebd5
api=$(k config view --minify -o jsonpath='{.clusters[0].cluster.server}')
if [[ ! "$api" =~ ^https://127\.0\.0\.1:[0-9]+$ || "$(k get nodes -o name)" != "node/$cluster-control-plane" ]]; then
    printf 'Expected the new single-node loopback Kind cluster\n' >&2
    exit 1
fi
k version -o json | jq -er '.serverVersion.gitVersion'
k wait --for=condition=Ready "node/$cluster-control-plane" --timeout=90s
k create namespace "$controller"
k create namespace "$workers"
k wait --for=create serviceaccount/default --namespace "$workers" --timeout=30s
k config set-context "kind-$cluster" --namespace "$controller"
helm template "$account" "$repo/helm/gradient-autoscaler" --namespace "$controller" \
    --show-only templates/rbac.yaml \
    --set-string "connections.ops.kubernetes.namespace=$workers,connections.ops.apiKeySecret.name=unused,connections.ops.apiKeySecret.key=unused" |
    k apply -f -

k config view --minify --raw -o jsonpath='{.clusters[0].cluster.certificate-authority-data}' |
    base64 --decode > "$scratch/ca.pem"
k create token "$account" --namespace "$controller" --duration=10m > "$scratch/token"
k config view --minify --raw -o json |
    jq --arg token "$scratch/token" --arg namespace "$workers" '
        .users[0].user = {tokenFile: $token} | .contexts[0].context.namespace = $namespace
    ' > "$scratch/controller-kubeconfig"
k_controller auth can-i create secrets --quiet
for verb in get list delete; do
    if [[ "$(k_controller auth can-i "$verb" secrets)" != no ]]; then
        printf 'Expected controller to be denied %s secrets\n' "$verb" >&2
        exit 1
    fi
done

if [[ $# == 2 ]]; then
    mkdir "$scratch/pg-socket"
    initdb -D "$scratch/pg-data" --no-locale --encoding=UTF8 --auth=trust --username=receipt_test > /dev/null
    pg_ctl -D "$scratch/pg-data" -l "$scratch/postgresql.log" -w \
        -o "-c listen_addresses='' -k $scratch/pg-socket" start
    env -i PATH="$PATH" HOME="$scratch" SSL_CERT_FILE="$SSL_CERT_FILE" \
        PGHOST="$scratch/pg-socket" PGUSER=receipt_test PGDATABASE=postgres \
        GRADIENT_MATCHED_TEST_DIR="$scratch" GRADIENT_REGISTRATION_RESTART_PROBE="$2" \
        GRADIENT_PUBLICATION_TEST_API="$api" GRADIENT_PUBLICATION_TEST_NAMESPACE="$workers" \
        GRADIENT_PUBLICATION_TEST_CA="$scratch/ca.pem" GRADIENT_PUBLICATION_TEST_TOKEN="$scratch/token" \
        "$1" --ignored --exact --test-threads 1 "${matched_tests[@]}"
    exit
fi

GRADIENT_PUBLICATION_TEST_API="$api" GRADIENT_PUBLICATION_TEST_NAMESPACE="$workers" \
    GRADIENT_PUBLICATION_TEST_CA="$scratch/ca.pem" GRADIENT_PUBLICATION_TEST_TOKEN="$scratch/token" \
    GRADIENT_PUBLICATION_TEST_SECRET_UID="$scratch/secret-uid" \
    cargo test --locked -p gradient-autoscaler --test kubernetes publication_against_real_kubernetes -- --ignored --exact

metadata=$(k get pods --namespace "$workers" -o json |
    jq -er 'select(.items | length == 1) | .items[0].metadata | [.name, .uid] | @tsv')
read -r pod uid <<< "$metadata"
k get secret "$pod" --namespace "$workers" -o json |
    jq -e --arg name "$pod" --arg uid "$uid" --arg secret_uid "$(<"$scratch/secret-uid")" '
        .metadata.ownerReferences == [{apiVersion: "v1", kind: "Pod", name: $name, uid: $uid}]
        and .metadata.uid == $secret_uid and .type == "Opaque"
        and (.data.peers | @base64d | endswith(":worker-token\n"))
    ' > /dev/null
k_controller delete pod "$pod" --wait=false
k wait --for=delete "secret/$pod" --namespace "$workers" --timeout=60s
