//! MaiChat loads the native engine in-process, so the standalone CLI's
//! arg0 setup never ran. Share its search tool only with local Windows shells.
use std::collections::HashMap;
use std::env;
use std::path::Path;

pub(crate) fn prepend(env_map: &mut HashMap<String, String>) {
    if let Ok(exe) = env::current_exe()
        && let Some(app_dir) = exe.parent()
    {
        prepend_from(app_dir, env_map);
    }
}

fn prepend_from(app_dir: &Path, env_map: &mut HashMap<String, String>) {
    let tools = app_dir.join("connector").join("codex-path");
    if !tools.join("rg.exe").is_file() {
        return;
    }
    // Use only the child environment after policy filtering. Do not restore
    // excluded parent variables or leave competing Path/PATH entries.
    let current = env_map.get("PATH").or_else(|| {
        env_map
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case("PATH"))
            .map(|(_, value)| value)
    });
    let rest = current
        .filter(|value| !value.is_empty())
        .into_iter()
        .flat_map(env::split_paths)
        .filter(|entry| !entry.as_os_str().eq_ignore_ascii_case(tools.as_os_str()));
    let paths = std::iter::once(tools.clone()).chain(rest);
    let Some(value) = env::join_paths(paths)
        .ok()
        .and_then(|value| value.into_string().ok())
    else {
        return;
    };
    env_map.retain(|key, _| !key.eq_ignore_ascii_case("PATH"));
    env_map.insert("PATH".to_owned(), value);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn locating_the_bundle_does_not_mutate_the_process() {
        let parent = env::var_os("PATH");
        prepend(&mut HashMap::new());
        assert_eq!(env::var_os("PATH"), parent);
    }

    #[test]
    fn only_the_child_gets_the_bundled_search_directory() {
        let parent = env::var_os("PATH");
        let root = env::temp_dir().join(format!("MaiChat 代码 rg-{}", std::process::id()));
        let tools = root.join("connector").join("codex-path");
        let other = root.join("other tools");
        let mut child = HashMap::from([
            ("Path".to_owned(), other.display().to_string()),
            ("PATHEXT".to_owned(), ".EXE;.CMD".to_owned()),
        ]);
        let original = child.clone();
        fs::create_dir(&root).unwrap();
        fs::create_dir_all(&tools).unwrap();
        prepend_from(&root, &mut child);
        assert_eq!(child, original);
        fs::write(tools.join("rg.exe"), b"fixture only").unwrap();
        prepend_from(&root, &mut child);
        prepend_from(&root, &mut child);
        assert_eq!(child.len(), 2);
        assert_eq!(child["PATHEXT"], ".EXE;.CMD");
        assert_eq!(
            env::split_paths(&child["PATH"]).collect::<Vec<_>>(),
            [tools.clone(), other]
        );
        let mut empty = HashMap::new();
        prepend_from(&root, &mut empty);
        assert_eq!(
            env::split_paths(&empty["PATH"]).collect::<Vec<_>>(),
            [tools]
        );
        assert_eq!(env::var_os("PATH"), parent);
        fs::remove_dir_all(root).unwrap();
    }
}
