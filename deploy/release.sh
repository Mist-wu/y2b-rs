#!/usr/bin/env bash
# 在 Mac 上构建当前提交并发布到服务器：deploy/release.sh [ssh 主机，默认 y2b]
# 二进制、pi/ 和部署脚本都取自同一个提交；停服、备份、切换和回滚由 deploy-app.sh 负责。
set -euo pipefail
cd "$(dirname "$0")/.."

host=${1:-y2b}
target=x86_64-unknown-linux-musl

if [[ -n $(git status --porcelain) ]]; then
  echo "工作区有未提交的改动，release 无法对应到提交；先 commit" >&2
  exit 1
fi
release_id=$(git rev-parse --short=12 HEAD)
remote_dir=/tmp/y2b-release-$release_id
remote_binary=/tmp/y2b-$release_id

cargo zigbuild --release --target "$target"

# shellcheck disable=SC2029  # 远端路径由本机的提交号决定
git archive HEAD pi config.example.toml deploy Cargo.lock |
  ssh "$host" "rm -rf $remote_dir && install -d $remote_dir && tar -xf - -C $remote_dir"
scp "target/$target/release/y2b" "$host:$remote_binary"
# shellcheck disable=SC2029
ssh "$host" "sudo bash $remote_dir/deploy/deploy-app.sh $remote_binary && rm -rf $remote_dir $remote_binary"
