//! TG 社交桥 sidecar：随主程序启动 tg-bridge serve，数据目录在 app data 下。
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;

static CHILD: Mutex<Option<Child>> = Mutex::new(None);

fn resolve_bridge_binary() -> Option<PathBuf> {
  #[cfg(windows)]
  let exe_name = "tg-bridge.exe";
  #[cfg(not(windows))]
  let exe_name = "tg-bridge";

  if let Ok(cur_exe) = std::env::current_exe() {
    if let Some(dir) = cur_exe.parent() {
      let bundled = dir.join(exe_name);
      if bundled.is_file() {
        return Some(bundled);
      }
    }
  }
  // 开发模式：src-tauri/binaries/tg-bridge-<target-triple>[.exe]
  let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
  let target_triple = if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
    "aarch64-apple-darwin"
  } else if cfg!(all(target_os = "macos", target_arch = "x86_64")) {
    "x86_64-apple-darwin"
  } else if cfg!(all(target_os = "windows", target_arch = "x86_64")) {
    "x86_64-pc-windows-msvc"
  } else if cfg!(all(target_os = "windows", target_arch = "aarch64")) {
    "aarch64-pc-windows-msvc"
  } else if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
    "x86_64-unknown-linux-gnu"
  } else if cfg!(all(target_os = "linux", target_arch = "aarch64")) {
    "aarch64-unknown-linux-gnu"
  } else {
    ""
  };
  if !target_triple.is_empty() {
    let dev_name = if cfg!(windows) {
      format!("tg-bridge-{target_triple}.exe")
    } else {
      format!("tg-bridge-{target_triple}")
    };
    let dev_path = manifest_dir.join("binaries").join(dev_name);
    if dev_path.is_file() {
      return Some(dev_path);
    }
  }
  None
}

/// 启动桥（幂等：已在跑则跳过）。失败只记日志，不阻断主程序。
pub fn spawn(app_data_dir: &PathBuf) {
  let mut guard = match CHILD.lock() {
    Ok(g) => g,
    Err(_) => return,
  };
  if let Some(child) = guard.as_mut() {
    if matches!(child.try_wait(), Ok(None)) {
      return;
    }
    *guard = None;
  }
  let Some(bin) = resolve_bridge_binary() else {
    eprintln!("[tg-bridge] 未找到 sidecar 二进制，社交页将显示未连接");
    return;
  };
  let data_dir = app_data_dir.join("tg-bridge");
  if let Err(e) = std::fs::create_dir_all(&data_dir) {
    eprintln!("[tg-bridge] 创建数据目录失败: {e}");
    return;
  }
  let mut cmd = Command::new(&bin);
  cmd
    .arg("serve")
    .arg("socks5://127.0.0.1:10808")
    .current_dir(&data_dir)
    .stdin(Stdio::null())
    .stdout(Stdio::null())
    .stderr(Stdio::null());
  #[cfg(windows)]
  {
    use std::os::windows::process::CommandExt;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    cmd.creation_flags(CREATE_NO_WINDOW);
  }
  match cmd.spawn() {
    Ok(child) => {
      eprintln!("[tg-bridge] 已启动 pid={} data={}", child.id(), data_dir.display());
      *guard = Some(child);
    }
    Err(e) => eprintln!("[tg-bridge] 启动失败: {e}"),
  }
}

pub fn shutdown() {
  if let Ok(mut guard) = CHILD.lock() {
    if let Some(mut child) = guard.take() {
      let _ = child.kill();
      let _ = child.wait();
    }
  }
}
