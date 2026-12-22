use super::choose;
use anyhow::{Result, ensure};
use nice_sync::mesh;
use std::{collections::BTreeMap, path::Path};

fn children(files: &BTreeMap<String, u64>, prefix: &str) -> Vec<(String, Option<u64>)> {
    let mut items = BTreeMap::new();
    for (path, size) in files.range(prefix.to_string()..) {
        let Some(rest) = path.strip_prefix(prefix) else {
            break;
        };
        if let Some((dir, _)) = rest.split_once('/') {
            items.insert(dir.to_owned(), None);
        } else {
            items.insert(rest.to_owned(), Some(*size));
        }
    }
    let mut rows: Vec<_> = items.into_iter().collect();
    rows.sort_by_key(|(_, size)| size.is_some());
    rows
}

pub(super) fn browse(state: &Path) -> Result<()> {
    let status = mesh::snapshot(state)?;
    ensure!(!status.conflict, "Сначала объедините редакции конфигурации");
    let sources = status.incoming();
    let labels: Vec<_> = sources
        .iter()
        .map(|(from, name, path)| format!("{from}  →  {name}    {}", path.display()))
        .collect();
    let refs: Vec<_> = labels.iter().map(String::as_str).collect();
    if refs.is_empty() {
        choose("Файлы  /  Нет входящих папок", &["Закрыть"], &mut 0)?;
        return Ok(());
    }
    let mut current = 0;
    while let Some(i) = choose("Файлы  /  Входящие папки", &refs, &mut current)? {
        let (from, name, root) = sources[i];
        let (time, files) = mesh::browse_catalog(state, from, name)?;
        let mut stack = vec![];
        let mut prefix = String::new();
        let mut pos = 0;
        loop {
            let rows = children(&files, &prefix);
            let labels: Vec<_> = rows
                .iter()
                .map(|(name, size)| match size {
                    None => format!("▸  {name}"),
                    Some(n) => format!("·  {name}    {n} Б"),
                })
                .collect();
            let header = format!(
                "{from}  /  {name}  ·  Список изменён {} мин назад\n{}{}",
                time.elapsed().unwrap_or_default().as_secs() / 60,
                root.display(),
                if prefix.is_empty() {
                    String::new()
                } else {
                    format!(" / {}", prefix.trim_end_matches('/').replace('/', " / "))
                }
            );
            if labels.is_empty() {
                choose(&header, &["Нет файлов в снимке"], &mut 0)?;
                break;
            }
            match choose(
                &header,
                &labels.iter().map(String::as_str).collect::<Vec<_>>(),
                &mut pos,
            )? {
                Some(n) => {
                    let (file, size) = &rows[n];
                    if let Some(bytes) = size {
                        choose(
                            &format!("{header}\n{file}"),
                            &[&format!("{bytes} Б")],
                            &mut 0,
                        )?;
                    } else {
                        stack.push((prefix.len(), pos));
                        prefix.push_str(file);
                        prefix.push('/');
                        pos = 0;
                    }
                }
                None => {
                    let Some((len, prev)) = stack.pop() else {
                        break;
                    };
                    prefix.truncate(len);
                    pos = prev;
                }
            }
        }
    }
    Ok(())
}

#[test]
fn groups_one_level_without_matching_similar_names() {
    let files = BTreeMap::from([
        ("lab/a".into(), 2),
        ("lab/b/c".into(), 8),
        ("lab2/z".into(), 7),
    ]);
    assert_eq!(
        children(&files, "lab/"),
        vec![("b".into(), None), ("a".into(), Some(2))]
    );
}
