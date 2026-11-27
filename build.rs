use std::{env, process::Command};

fn main() {
    // `sqlx::migrate!` embeds ./migrations at compile time, but the macro's
    // own dependency tracking does not notice an edited migration file. Without
    // this, a schema change can be committed and the next build silently keeps
    // the previous schema -- which is how a test ends up asserting against a
    // column that does not exist.
    println!("cargo:rerun-if-changed=migrations");

    println!("cargo:rerun-if-env-changed=POLYCOPY_RELEASE_COMMIT");
    let git_commit = env::var("POLYCOPY_RELEASE_COMMIT")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(git_head_commit)
        .unwrap_or_else(|| "unknown".to_owned());
    println!("cargo:rustc-env=POLYCOPY_BUILD_GIT_COMMIT={git_commit}");
}

fn git_head_commit() -> Option<String> {
    let output = Command::new("git")
        .args(["rev-parse", "HEAD"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let commit = String::from_utf8(output.stdout).ok()?;
    let commit = commit.trim();
    (!commit.is_empty()).then(|| commit.to_owned())
}
