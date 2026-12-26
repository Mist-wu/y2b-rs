#![allow(clippy::disallowed_methods)]

mod tests {
    use std::fs;
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::path::{Path, PathBuf};
    use std::process::Output;
    use y2b_rs::db::CURRENT_SCHEMA_VERSION;

    fn write_executable(path: &Path, content: &str) {
        fs::write(path, content).unwrap();
        let mut permissions = fs::metadata(path).unwrap().permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(path, permissions).unwrap();
    }

    const OLD_DEPLOY_REVISION: &str = "aaaaaaaaaaaa";
    const NEW_DEPLOY_REVISION: &str = "bbbbbbbbbbbb";

    struct DeployFixture {
        _temp: tempfile::TempDir,
        command: std::process::Command,
        app_root: PathBuf,
        state_dir: PathBuf,
        database: PathBuf,
        current: PathBuf,
        hold: PathBuf,
        service_state: PathBuf,
        systemctl_log: PathBuf,
        events: PathBuf,
    }

    fn deploy_fixture(scenario: &'static str, schema_version: i64) -> DeployFixture {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().to_path_buf();
        let bin_dir = root.join("stub-bin");
        let app_root = root.join("opt/y2b");
        let state_dir = root.join("var/lib/y2b");
        let unit_dir = root.join("etc/systemd/system");
        let local_bin = root.join("usr/local/bin");
        let local_sbin = root.join("usr/local/sbin");
        let old_release = app_root.join("releases").join(OLD_DEPLOY_REVISION);
        for directory in [
            bin_dir.clone(),
            state_dir.join("backups"),
            unit_dir.clone(),
            local_bin.clone(),
            local_sbin.clone(),
            root.join("etc/y2b"),
            old_release.join("pi"),
            old_release.join("deploy"),
        ] {
            fs::create_dir_all(directory).unwrap();
        }

        let y2b_stub = r#"#!/usr/bin/env bash
set -euo pipefail
line=" $* "
target=$(readlink "$DEPLOY_TEST_CURRENT" 2>/dev/null || printf 'none')

value_for() {
  local wanted=$1
  shift
  while (( $# > 0 )); do
    if [[ $1 == "$wanted" ]]; then
      printf '%s\n' "$2"
      return
    fi
    shift
  done
  return 1
}

record_event() {
  printf '%s\n' "$1" >>"$DEPLOY_TEST_EVENTS"
}

if [[ "$line" == *" maintenance acquire "* ]]; then
  owner=$(value_for --owner "$@")
  [[ ! -e "$DEPLOY_TEST_HOLD" ]] || exit 1
  printf '%s\n' "$owner" >"$DEPLOY_TEST_HOLD"
  record_event "acquire:$owner"
  printf 'acquired\n'
elif [[ "$line" == *" maintenance renew "* ]]; then
  owner=$(value_for --owner "$@")
  [[ -f "$DEPLOY_TEST_HOLD" && $(<"$DEPLOY_TEST_HOLD") == "$owner" ]] || exit 1
  printf 'renewed\n'
elif [[ "$line" == *" maintenance status "* ]]; then
  if [[ "$line" != *" --owner "* ]]; then
    # 健康检查探针：观察者视角不要求持锁，只证明进程能打开数据库并响应。
    printf '%s\n' '{"checked_at":"test","idle":true,"hold":null,"expired_hold":null,"blockers":[]}'
    exit 0
  fi
  owner=$(value_for --owner "$@")
  [[ -f "$DEPLOY_TEST_HOLD" && $(<"$DEPLOY_TEST_HOLD") == "$owner" ]] || exit 1
  if [[ "$DEPLOY_TEST_SCENARIO" == blocker ]]; then
    printf '%s\n' '{"checked_at":"test","idle":false,"hold":null,"expired_hold":null,"blockers":[{"kind":"active_claims","count":1,"details":["job-42:upload:worker-7"]}]}'
  else
    printf '%s\n' '{"checked_at":"test","idle":true,"hold":null,"expired_hold":null,"blockers":[]}'
  fi
elif [[ "$line" == *" maintenance release "* ]]; then
  owner=$(value_for --owner "$@")
  [[ -f "$DEPLOY_TEST_HOLD" && $(<"$DEPLOY_TEST_HOLD") == "$owner" ]] || exit 1
  rm -f "$DEPLOY_TEST_HOLD"
  record_event "release:$target"
  printf 'released\n'
elif [[ "$line" == *" config-check "* ]]; then
  record_event 'preflight:config-check'
elif [[ "$line" == *" migrate --database "* ]]; then
  printf 'new-database\n' >"$DEPLOY_TEST_DATABASE"
  printf '__SCHEMA__\n'
elif [[ "$line" == *" schema-version "* ]]; then
  printf '__SCHEMA__\n'
elif [[ "$line" == *" check "* ]]; then
  baseline="$DEPLOY_TEST_BASELINE"
  if [[ -f "$baseline" ]]; then
    # 模拟真实 check：y2b 自身二进制漂移仅告警，不算失败。
    previous_y2b=$(jq -r '.y2b' "$baseline")
    if [[ -n "$previous_y2b" && "$previous_y2b" != "$target" ]]; then
      record_event 'baseline:y2b-drift-tolerated'
    fi
  fi
  if [[ "$line" == *" --write-baseline "* ]]; then
    [[ -f "$baseline" ]] || printf '{"items":[]}\n' >"$baseline"
    jq --arg target "$target" '.y2b=$target | .external="external-stable"' \
      "$baseline" >"$baseline.new"
    mv "$baseline.new" "$baseline"
  fi
else
  echo "未预期的 y2b 参数: $*" >&2
  exit 2
fi
"#
        .replace("__SCHEMA__", &CURRENT_SCHEMA_VERSION.to_string());
        let candidate = bin_dir.join("y2b");
        write_executable(&candidate, &y2b_stub);

        let current = app_root.join("current");
        write_executable(&old_release.join("y2b"), &y2b_stub);
        for resource in [
            "y2b-extension.ts",
            "policy.json",
            "audit-policy.json",
            "brawl-stars-glossary.json",
        ] {
            fs::write(old_release.join("pi").join(resource), resource).unwrap();
        }
        fs::write(old_release.join("Cargo.lock"), "old lock\n").unwrap();
        write_executable(
            &old_release.join("deploy/y2b-set-deepseek-key.py"),
            "#!/usr/bin/env python3\n",
        );
        symlink(format!("releases/{OLD_DEPLOY_REVISION}"), &current).unwrap();
        symlink("current/pi", app_root.join("pi")).unwrap();
        symlink("current/Cargo.lock", app_root.join("Cargo.lock")).unwrap();
        symlink("current/deploy", app_root.join("deploy")).unwrap();
        symlink(current.join("y2b"), local_bin.join("y2b")).unwrap();

        let database = state_dir.join("state.db");
        fs::write(&database, "old-database\n").unwrap();
        let config = root.join("etc/y2b/config.toml");
        fs::write(
            &config,
            format!(
                "[runtime]\ndatabase = \"{}\"\n[ai]\nextension = \"{}/pi/y2b-extension.ts\"\npolicy = \"{}/pi/policy.json\"\n",
                database.display(),
                app_root.display(),
                app_root.display()
            ),
        )
        .unwrap();
        let env_file = root.join("etc/y2b/y2b.env");
        fs::write(&env_file, "YOUTUBE_API_KEY=test-only\n").unwrap();
        let mut env_permissions = fs::metadata(&env_file).unwrap().permissions();
        env_permissions.set_mode(0o600);
        fs::set_permissions(&env_file, env_permissions).unwrap();

        let service_state = root.join("service-state");
        fs::write(&service_state, "active\n").unwrap();
        let systemctl_log = root.join("systemctl.log");
        let events = root.join("events.log");
        write_executable(
            &bin_dir.join("systemctl"),
            r#"#!/usr/bin/env bash
set -euo pipefail
target=$(readlink "$DEPLOY_TEST_CURRENT" 2>/dev/null || printf 'none')
content=$(<"$DEPLOY_TEST_DATABASE")
printf '%s target=%s database=%s\n' "$*" "$target" "$content" >>"$DEPLOY_TEST_SYSTEMCTL_LOG"
line=" $* "
if [[ ${1:-} == stop ]]; then
  printf 'inactive\n' >"$DEPLOY_TEST_SERVICE_STATE"
  printf 'stop:%s:%s\n' "$target" "$content" >>"$DEPLOY_TEST_EVENTS"
elif [[ ${1:-} == start ]]; then
  if [[ "$DEPLOY_TEST_SCENARIO" == health_failure && "$target" == "releases/bbbbbbbbbbbb" ]]; then
    printf 'failed\n' >"$DEPLOY_TEST_SERVICE_STATE"
  else
    printf 'active\n' >"$DEPLOY_TEST_SERVICE_STATE"
  fi
  printf 'start:%s:%s\n' "$target" "$content" >>"$DEPLOY_TEST_EVENTS"
elif [[ ${1:-} == is-active || "$line" == *" status "* ]]; then
  [[ $(<"$DEPLOY_TEST_SERVICE_STATE") == active ]] && exit 0
  exit 3
elif [[ ${1:-} == show ]]; then
  printf '4242\n0\n'
elif [[ ${1:-} == daemon-reload || ${1:-} == enable ]]; then
  :
else
  echo "未预期的 systemctl 参数: $*" >&2
  exit 2
fi
"#,
        );

        let sqlite3_stub = r#"#!/usr/bin/env bash
set -euo pipefail
database=$1
query=$2
if [[ "$query" == .backup\ * ]]; then
  target=${query#.backup \'}
  cp "$database" "${target%\'}"
elif [[ "$query" == *integrity_check* ]]; then
  if grep -q '^damaged' "$database"; then
    printf 'row 1 broken\nrow 2 missing\n'
  else
    printf 'ok\n'
  fi
elif [[ "$query" == *sqlite_master* && $(<"$database") == new-database* ]]; then
  printf '1\n'
elif [[ "$query" == *sqlite_master* ]]; then
  printf '%s\n' "$DEPLOY_TEST_MAINTENANCE_HOLD_TABLE"
elif [[ "$query" == *schema_migrations* && $(<"$database") == new-database* ]]; then
  printf '__SCHEMA__\n'
elif [[ "$query" == *schema_migrations* ]]; then
  printf '%s\n' "$DEPLOY_TEST_SCHEMA_VERSION"
else
  echo "未预期的 sqlite3 查询: $query" >&2
  exit 2
fi
"#
        .replace("__SCHEMA__", &CURRENT_SCHEMA_VERSION.to_string());
        write_executable(&bin_dir.join("sqlite3"), &sqlite3_stub);

        let python = std::process::Command::new("python3")
            .args(["-c", "import sys; print(sys.executable)"])
            .output()
            .unwrap();
        assert!(python.status.success());
        let python = String::from_utf8(python.stdout).unwrap().trim().to_owned();
        write_executable(
            &bin_dir.join("python3"),
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ ${{1:-}} == *y2b-set-deepseek-key.py ]]; then
  exit 0
fi
exec "{python}" "$@"
"#
            ),
        );
        // macOS 的 mv 不支持 -T；测试桩用 rename(2) 提供同样的原子替换语义。
        write_executable(
            &bin_dir.join("mv"),
            &r#"#!/usr/bin/env bash
set -euo pipefail
operands=()
for argument in "$@"; do
  [[ "$argument" == -* ]] || operands+=("$argument")
done
(( ${#operands[@]} == 2 )) || { echo "mv 测试桩参数错误: $*" >&2; exit 2; }
exec "__PYTHON__" -c 'import os, sys; os.replace(sys.argv[1], sys.argv[2])' "${operands[@]}"
"#
            .replace("__PYTHON__", &python),
        );

        let owner = std::process::Command::new("sh")
            .args(["-c", "printf '%s:%s' \"$(id -un)\" \"$(id -gn)\""])
            .output()
            .unwrap();
        assert!(owner.status.success());
        let path = format!(
            "{}:{}",
            bin_dir.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let hold = root.join("maintenance-hold");
        let baseline = state_dir.join("dependency-baseline.json");

        let mut command = std::process::Command::new("bash");
        command
            .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/deploy/deploy-app.sh"))
            .arg(&candidate)
            .env("PATH", path)
            .env("Y2B_APP_ROOT", &app_root)
            .env("Y2B_STATE_DIR", &state_dir)
            .env("Y2B_DATABASE", &database)
            .env("Y2B_CONFIG", &config)
            .env("Y2B_ENV_FILE", &env_file)
            .env("Y2B_SYSTEMD_UNIT_DIR", &unit_dir)
            .env("Y2B_BIN_LINK", local_bin.join("y2b"))
            .env("Y2B_KEY_TOOL_LINK", local_sbin.join("y2b-set-deepseek-key"))
            .env("Y2B_SERVICE", "y2b-test.service")
            .env(
                "Y2B_CREDENTIAL_OWNER",
                String::from_utf8(owner.stdout).unwrap(),
            )
            .env("Y2B_REVISION", NEW_DEPLOY_REVISION)
            .env("Y2B_DEPLOY_TIMESTAMP", "20260901T010203Z")
            .env("Y2B_IDLE_INTERVAL_SECONDS", "0")
            .env("Y2B_HEALTH_INTERVAL_SECONDS", "0")
            .env("Y2B_HEALTH_MAX_CHECKS", "2")
            .env("Y2B_HEALTH_WINDOW_SECONDS", "0")
            .env("Y2B_HOLD_LEASE_SECONDS", "60")
            .env("Y2B_RELEASE_KEEP", "5")
            .env("DEPLOY_TEST_SCENARIO", scenario)
            .env("DEPLOY_TEST_SCHEMA_VERSION", schema_version.to_string())
            .env(
                "DEPLOY_TEST_MAINTENANCE_HOLD_TABLE",
                if schema_version >= 22 { "1" } else { "0" },
            )
            .env("DEPLOY_TEST_CURRENT", &current)
            .env("DEPLOY_TEST_DATABASE", &database)
            .env("DEPLOY_TEST_HOLD", &hold)
            .env("DEPLOY_TEST_SERVICE_STATE", &service_state)
            .env("DEPLOY_TEST_SYSTEMCTL_LOG", &systemctl_log)
            .env("DEPLOY_TEST_EVENTS", &events)
            .env("DEPLOY_TEST_BASELINE", baseline);

        DeployFixture {
            _temp: temp,
            command,
            app_root,
            state_dir,
            database,
            current,
            hold,
            service_state,
            systemctl_log,
            events,
        }
    }

    impl DeployFixture {
        fn write_baseline(&self, y2b: &str, external: &str) -> serde_json::Value {
            use sha2::{Digest, Sha256};
            let items: Vec<_> = [
                ("pi-policy", "policy.json"),
                ("pi-audit-policy", "audit-policy.json"),
                ("brawl-stars-glossary", "brawl-stars-glossary.json"),
            ]
            .into_iter()
            .map(|(name, file)| {
                let path = self.app_root.join("pi").join(file);
                let hash = format!("{:x}", Sha256::digest(fs::read(&path).unwrap()));
                serde_json::json!({"name": name, "path": path, "sha256": hash})
            })
            .collect();
            let baseline = serde_json::json!({"y2b": y2b, "external": external, "items": items});
            fs::write(
                self.state_dir.join("dependency-baseline.json"),
                serde_json::to_vec_pretty(&baseline).unwrap(),
            )
            .unwrap();
            baseline
        }

        fn run(&mut self, idle_max_checks: usize) -> Output {
            self.command
                .env("Y2B_IDLE_MAX_CHECKS", idle_max_checks.to_string())
                .output()
                .unwrap()
        }
    }

    fn output_detail(output: &Output) -> String {
        format!(
            "stdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    }

    #[test]
    fn deploy_reports_blocker_and_refuses_before_install() {
        let mut fixture = deploy_fixture("blocker", CURRENT_SCHEMA_VERSION);
        let output = fixture.run(1);
        assert!(!output.status.success());
        let detail = output_detail(&output);
        assert!(detail.contains("kind=active_claims count=1"), "{detail}");
        assert!(detail.contains("job-42:upload:worker-7"), "{detail}");
        assert!(!fixture.systemctl_log.exists());
        assert!(
            !fixture
                .app_root
                .join("releases")
                .join(NEW_DEPLOY_REVISION)
                .exists()
        );
    }

    #[test]
    fn deploy_rollback_restores_dependency_baseline_with_release() {
        let mut fixture = deploy_fixture("health_failure", CURRENT_SCHEMA_VERSION);
        let baseline = fixture.write_baseline(
            &format!("releases/{OLD_DEPLOY_REVISION}"),
            "external-stable",
        );
        let output = fixture.run(3);
        assert!(!output.status.success());
        let detail = output_detail(&output);
        assert!(
            detail.contains("成对回滚完成，旧 release 已通过健康检查"),
            "{detail}"
        );
        assert!(!detail.contains("自动回滚未完整成功"), "{detail}");
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(
                &fs::read(fixture.state_dir.join("dependency-baseline.json")).unwrap()
            )
            .unwrap(),
            baseline
        );
        // 新版检查允许自身二进制变更，回滚后恢复与旧 release 对应的依赖基线。
        let events = fs::read_to_string(&fixture.events).unwrap();
        assert!(events.contains("baseline:y2b-drift-tolerated"), "{events}");
        assert_eq!(
            fs::read_link(&fixture.current).unwrap(),
            PathBuf::from(format!("releases/{OLD_DEPLOY_REVISION}"))
        );
        assert_eq!(
            fs::read_to_string(&fixture.database).unwrap(),
            "old-database\n"
        );
        assert_eq!(
            fs::read_to_string(&fixture.service_state).unwrap(),
            "active\n"
        );
        assert!(!fixture.hold.exists());
    }

    #[test]
    fn successful_deploy_releases_hold_after_new_service_is_healthy() {
        let mut fixture = deploy_fixture("success", CURRENT_SCHEMA_VERSION);
        let output = fixture.run(3);
        assert!(output.status.success(), "{}", output_detail(&output));
        assert!(!fixture.hold.exists());
        assert!(fixture.current.join("deploy/service-health.sh").is_file());
        let events = fs::read_to_string(&fixture.events).unwrap();
        let start = events
            .find(&format!(
                "start:releases/{NEW_DEPLOY_REVISION}:new-database"
            ))
            .unwrap();
        let release = events
            .find(&format!("release:releases/{NEW_DEPLOY_REVISION}"))
            .unwrap();
        assert!(start < release, "{events}");
        assert_eq!(
            fs::read_to_string(&fixture.service_state).unwrap(),
            "active\n"
        );
    }

    #[test]
    fn deploy_rejects_database_without_maintenance_hold() {
        let mut fixture = deploy_fixture("success", 21);
        let output = fixture.run(3);
        assert!(!output.status.success(), "{}", output_detail(&output));
        let detail = output_detail(&output);
        assert!(detail.contains("schema v21"), "{detail}");
        assert!(detail.contains("不再执行无锁自举"), "{detail}");
        assert!(detail.contains("restore.sh"), "{detail}");
        assert!(!fixture.hold.exists());
        assert_eq!(
            fs::read_link(&fixture.current).unwrap(),
            PathBuf::from(format!("releases/{OLD_DEPLOY_REVISION}"))
        );
        assert_eq!(
            fs::read_to_string(&fixture.database).unwrap(),
            "old-database\n"
        );
        let events = fs::read_to_string(&fixture.events).unwrap();
        assert!(!events.contains("acquire:"), "{events}");
        assert!(!events.contains("stop:"), "{events}");
    }
    struct RestoreFixture {
        _temp: tempfile::TempDir,
        command: std::process::Command,
        state_dir: PathBuf,
        backup: PathBuf,
        service_state: PathBuf,
        systemctl_log: PathBuf,
        fail_start_once: PathBuf,
    }

    fn restore_fixture() -> RestoreFixture {
        let temp = tempfile::tempdir().unwrap();
        let state_dir = temp.path().join("data");
        let bin_dir = temp.path().join("bin");
        fs::create_dir_all(&state_dir).unwrap();
        fs::create_dir_all(&bin_dir).unwrap();
        let backup = temp.path().join("backup.db");
        fs::write(&backup, format!("new-v{CURRENT_SCHEMA_VERSION}")).unwrap();

        let sqlite3 = bin_dir.join("sqlite3");
        write_executable(
            &sqlite3,
            r#"#!/usr/bin/env bash
set -euo pipefail
database=$1
query=$2
case "$query" in
  *integrity_check*)
    if grep -q '^damaged' "$database"; then
      printf 'row 1 missing\nrow 2 broken\n'
    else
      printf 'ok\n'
    fi
    ;;
  *sqlite_master*) printf '4\n' ;;
  *MAX\(version\)*)
    content=$(<"$database")
    if [[ "$content" =~ v([0-9]+) ]]; then
      printf '%s\n' "${BASH_REMATCH[1]}"
    else
      echo "无法读取测试 schema" >&2
      exit 2
    fi
    ;;
  *) echo "未预期的 sqlite 查询: $query" >&2; exit 2 ;;
esac
"#,
        );

        let systemctl = bin_dir.join("systemctl");
        write_executable(
            &systemctl,
            r#"#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$1" >>"$RESTORE_TEST_SYSTEMCTL_LOG"
case "$1" in
  is-active)
    [[ $(<"$RESTORE_TEST_SERVICE_STATE") == active ]] && exit 0
    exit 3
    ;;
  stop) printf 'inactive\n' >"$RESTORE_TEST_SERVICE_STATE" ;;
  start)
    if [[ -f "$RESTORE_TEST_FAIL_START_ONCE" ]]; then
      rm -f "$RESTORE_TEST_FAIL_START_ONCE"
      exit 1
    fi
    printf 'active\n' >"$RESTORE_TEST_SERVICE_STATE"
    ;;
  show) printf '4242\n0\n' ;;
  *) exit 2 ;;
esac
"#,
        );
        let y2b = bin_dir.join("y2b");
        let y2b_script = r#"#!/usr/bin/env bash
set -euo pipefail
case "${1:-}" in
  schema-version) printf '__CURRENT_SCHEMA__\n' ;;
  maintenance) exit 0 ;;
  *) exit 2 ;;
esac
"#
        .replace("__CURRENT_SCHEMA__", &CURRENT_SCHEMA_VERSION.to_string());
        write_executable(&y2b, &y2b_script);

        let service_state = temp.path().join("service-state");
        fs::write(&service_state, "active\n").unwrap();
        let systemctl_log = temp.path().join("systemctl.log");
        let fail_start_once = temp.path().join("fail-start-once");

        let mut command = std::process::Command::new("bash");
        command
            .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/deploy/restore.sh"))
            .arg(&backup)
            .env("Y2B_STATE_DIR", &state_dir)
            .env_remove("Y2B_DATABASE")
            .env_remove("Y2B_SCHEMA_VERSION")
            .env("Y2B_SQLITE3", sqlite3)
            .env("Y2B_SYSTEMCTL", systemctl)
            .env("Y2B_BIN", y2b)
            .env("Y2B_HEALTH_INTERVAL_SECONDS", "0")
            .env("Y2B_HEALTH_WINDOW_SECONDS", "0")
            .env("Y2B_HEALTH_MAX_CHECKS", "2")
            .env("RESTORE_TEST_SERVICE_STATE", &service_state)
            .env("RESTORE_TEST_SYSTEMCTL_LOG", &systemctl_log)
            .env("RESTORE_TEST_FAIL_START_ONCE", &fail_start_once);

        RestoreFixture {
            _temp: temp,
            command,
            state_dir,
            backup,
            service_state,
            systemctl_log,
            fail_start_once,
        }
    }

    #[test]
    fn restore_rejects_corrupt_backup_before_stopping_service() {
        let mut fixture = restore_fixture();
        let database = fixture.state_dir.join("state.db");
        let old = format!("old-v{CURRENT_SCHEMA_VERSION}");
        fs::write(&database, &old).unwrap();
        fs::write(
            &fixture.backup,
            format!("damaged-v{CURRENT_SCHEMA_VERSION}"),
        )
        .unwrap();

        let output = fixture.command.output().unwrap();
        assert!(!output.status.success());
        assert_eq!(fs::read_to_string(database).unwrap(), old);
        assert!(!fixture.systemctl_log.exists());
    }

    #[test]
    fn restore_rolls_back_database_when_service_start_fails() {
        let mut fixture = restore_fixture();
        let database = fixture.state_dir.join("state.db");
        let old = format!("old-v{CURRENT_SCHEMA_VERSION}");
        fs::write(&database, &old).unwrap();
        fs::write(&fixture.fail_start_once, "fail\n").unwrap();

        let output = fixture.command.output().unwrap();
        assert!(!output.status.success());
        assert_eq!(fs::read_to_string(database).unwrap(), old);
        assert_eq!(
            fs::read_to_string(&fixture.service_state).unwrap(),
            "active\n"
        );
        let calls = fs::read_to_string(&fixture.systemctl_log).unwrap();
        assert!(calls.matches("start\n").count() >= 2);
    }
}
