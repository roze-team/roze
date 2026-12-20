use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{bail, Context};
use sha2::{Digest, Sha256};

use super::GenerateMode;

static PLAN_SEQUENCE: AtomicU64 = AtomicU64::new(0);

type ProjectSnapshot = BTreeMap<OsString, Entry>;

#[derive(Debug, PartialEq, Eq)]
enum Entry {
    Directory(ProjectSnapshot),
    File([u8; 32]),
    Other,
}

struct Change<'a> {
    path: PathBuf,
    before: Option<&'a Entry>,
    after: Option<&'a Entry>,
}

struct AppliedChange<'a> {
    change: &'a Change<'a>,
    installed: bool,
}

#[derive(Debug)]
struct ProjectLock(PathBuf);

impl Drop for ProjectLock {
    fn drop(&mut self) {
        let _ = fs::remove_dir(&self.0);
    }
}

#[derive(Debug)]
pub(super) struct GenerationPlan {
    target: PathBuf,
    workspace: PathBuf,
    staged: PathBuf,
    original: Option<ProjectSnapshot>,
    preserve_line_endings: bool,
    preserve_workspace: bool,
    _lock: ProjectLock,
}

impl GenerationPlan {
    pub(super) fn prepare(target: &Path, mode: GenerateMode) -> anyhow::Result<Self> {
        Self::prepare_inner(target, Some(mode))
    }

    pub(super) fn prepare_component(target: &Path) -> anyhow::Result<Self> {
        Self::prepare_inner(target, None)
    }

    fn prepare_inner(target: &Path, project_mode: Option<GenerateMode>) -> anyhow::Result<Self> {
        let target = absolute_target(target)?;
        let parent = target
            .parent()
            .context("generation target has no parent directory")?;
        let name = target
            .file_name()
            .context("generation target must name a project directory")?;
        let lock_path = parent.join(format!(
            ".rozectl-plan-lock-{}",
            crate::gate::content_digest(name.as_encoded_bytes()),
        ));
        fs::create_dir(&lock_path).with_context(|| {
            format!(
                "failed to acquire generation lock {} for {}; another generation may be in progress",
                lock_path.display(), target.display()
            )
        })?;
        let lock = ProjectLock(lock_path);

        if target.exists()
            && project_mode == Some(GenerateMode::Create)
            && fs::read_dir(&target)
                .with_context(|| format!("failed to read {}", target.display()))?
                .next()
                .is_some()
        {
            bail!(
                "{} already exists and is not empty; pass --update to preserve business files or --force to overwrite all generated files",
                target.display()
            );
        }
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let sequence = PLAN_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let workspace = parent.join(format!(
            ".rozectl-plan-{}-{nonce}-{sequence}",
            std::process::id()
        ));
        let staged = workspace.join(name);
        fs::create_dir(&workspace).with_context(|| {
            format!(
                "failed to create generation workspace {}",
                workspace.display()
            )
        })?;
        let mut plan = Self {
            target,
            workspace,
            staged,
            original: None,
            preserve_line_endings: project_mode == Some(GenerateMode::Update),
            preserve_workspace: false,
            _lock: lock,
        };
        if plan.target.exists() {
            plan.original = Some(copy_project(&plan.target, &plan.staged)?);
        } else {
            fs::create_dir_all(&plan.staged)
                .with_context(|| format!("failed to create {}", plan.staged.display()))?;
        }
        Ok(plan)
    }

    pub(super) fn staged(&self) -> &Path {
        &self.staged
    }

    pub(super) fn commit(mut self) -> anyhow::Result<()> {
        let Some(original) = &self.original else {
            if metadata_if_present(&self.target)?.is_some() {
                bail!(
                    "generation target appeared during generation: {}",
                    self.target.display()
                );
            }
            return move_entry(&self.staged, &self.target);
        };
        let updated = read_project(&self.staged)?;
        let mut changes = Vec::new();
        collect_changes(Path::new(""), original, &updated, &mut changes);

        let mut backup = self.workspace.join("previous");
        if backup == self.staged {
            backup = self.workspace.join("recovery");
        }
        let mut applied = Vec::new();
        for change in &changes {
            if let Err(error) = self.apply_change(change, &backup, &mut applied) {
                let failures = self.rollback(&backup, applied);
                if failures.is_empty() {
                    return Err(error);
                }
                self.preserve_workspace = true;
                bail!(
                    "{error:#}; generation rollback failed: {}; recovery files retained in {}",
                    failures.join("; "),
                    self.workspace.display(),
                );
            }
        }
        Ok(())
    }

    fn apply_change<'a>(
        &self,
        change: &'a Change<'a>,
        backup: &Path,
        applied: &mut Vec<AppliedChange<'a>>,
    ) -> anyhow::Result<()> {
        let target = self.target.join(&change.path);
        for parent in target
            .ancestors()
            .skip(1)
            .take_while(|parent| parent.starts_with(&self.target))
        {
            if !fs::symlink_metadata(parent)
                .with_context(|| format!("failed to inspect {}", parent.display()))?
                .is_dir()
            {
                bail!(
                    "generation path parent is no longer a directory: {}",
                    parent.display()
                );
            }
        }
        let matches_original = match (metadata_if_present(&target)?, change.before) {
            (None, None) => true,
            (Some(metadata), Some(before)) => read_entry(&target, metadata.file_type())? == *before,
            _ => false,
        };
        if !matches_original {
            bail!(
                "generation path changed or contains unmanaged entries: {}",
                target.display()
            );
        }
        // Cargo watches these inputs. A Windows checkout may differ from the
        // renderer only by CRLF. Keep the original file and modification time.
        if self.preserve_line_endings
            && matches!(
                change.path.extension().and_then(|ext| ext.to_str()),
                Some("rs" | "proto")
            )
            && matches!(change.before, Some(Entry::File(_)))
            && matches!(change.after, Some(Entry::File(_)))
        {
            let current = fs::read(&target)?;
            let generated = fs::read(self.staged.join(&change.path))?;
            if let (Ok(current), Ok(generated)) = (
                std::str::from_utf8(&current),
                std::str::from_utf8(&generated),
            ) {
                if current.ends_with('\n') == generated.ends_with('\n')
                    && current.lines().eq(generated.lines())
                {
                    return Ok(());
                }
            }
        }
        if change.before.is_some() {
            let saved = backup.join(&change.path);
            let parent = saved
                .parent()
                .context("generation backup path has no parent")?;
            fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
            move_entry(&target, &saved)?;
        }
        applied.push(AppliedChange {
            change,
            installed: false,
        });
        if change.after.is_some() {
            move_entry(&self.staged.join(&change.path), &target)?;
            applied
                .last_mut()
                .expect("just recorded the change")
                .installed = true;
        }
        Ok(())
    }

    fn rollback(&self, backup: &Path, applied: Vec<AppliedChange<'_>>) -> Vec<String> {
        let mut failures = Vec::new();
        for applied in applied.into_iter().rev() {
            let path = &applied.change.path;
            let target = self.target.join(path);
            if applied.installed {
                if let Err(error) = move_entry(&target, &self.staged.join(path)) {
                    failures.push(format!("{error:#}"));
                    continue;
                }
            }
            if applied.change.before.is_some() {
                if let Err(error) = move_entry(&backup.join(path), &target) {
                    failures.push(format!("{error:#}"));
                }
            }
        }
        failures
    }
}

impl Drop for GenerationPlan {
    fn drop(&mut self) {
        if !self.preserve_workspace {
            let _ = fs::remove_dir_all(&self.workspace);
        }
    }
}

fn collect_changes<'a>(
    parent: &Path,
    original: &'a ProjectSnapshot,
    updated: &'a ProjectSnapshot,
    changes: &mut Vec<Change<'a>>,
) {
    for (name, entry) in original {
        let path = parent.join(name);
        let after = updated.get(name);
        match (entry, after) {
            (Entry::Directory(before), Some(Entry::Directory(after))) => {
                collect_changes(&path, before, after, changes);
            }
            (_, Some(after)) if entry == after => {}
            _ => changes.push(Change {
                path,
                before: Some(entry),
                after,
            }),
        }
    }
    for (name, entry) in updated {
        if !original.contains_key(name) {
            changes.push(Change {
                path: parent.join(name),
                before: None,
                after: Some(entry),
            });
        }
    }
}

fn copy_project(source: &Path, destination: &Path) -> anyhow::Result<ProjectSnapshot> {
    let mut snapshot = ProjectSnapshot::new();
    fs::create_dir_all(destination)
        .with_context(|| format!("failed to create {}", destination.display()))?;
    for entry in
        fs::read_dir(source).with_context(|| format!("failed to read {}", source.display()))?
    {
        let entry = entry?;
        let path = entry.path();
        if should_skip(&path) {
            continue;
        }
        let next = destination.join(entry.file_name());
        let file_type = entry.file_type()?;
        let copied = if file_type.is_dir() {
            Entry::Directory(copy_project(&path, &next)?)
        } else if file_type.is_file() {
            fs::copy(&path, &next).with_context(|| {
                format!("failed to copy {} to {}", path.display(), next.display())
            })?;
            read_entry(&next, file_type)?
        } else {
            continue;
        };
        snapshot.insert(entry.file_name(), copied);
    }
    Ok(snapshot)
}

fn read_project(path: &Path) -> anyhow::Result<ProjectSnapshot> {
    fs::read_dir(path)
        .with_context(|| format!("failed to read {}", path.display()))?
        .map(|entry| {
            let entry = entry?;
            Ok((
                entry.file_name(),
                read_entry(&entry.path(), entry.file_type()?)?,
            ))
        })
        .collect()
}

fn metadata_if_present(path: &Path) -> anyhow::Result<Option<fs::Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).with_context(|| format!("failed to inspect {}", path.display())),
    }
}

fn read_entry(path: &Path, file_type: fs::FileType) -> anyhow::Result<Entry> {
    if file_type.is_dir() {
        return read_project(path).map(Entry::Directory);
    }
    if !file_type.is_file() {
        return Ok(Entry::Other);
    }
    let mut file =
        fs::File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let mut digest = Sha256::new();
    let mut buffer = [0_u8; 16 * 1024];
    loop {
        let count = file
            .read(&mut buffer)
            .with_context(|| format!("failed to read {}", path.display()))?;
        if count == 0 {
            return Ok(Entry::File(digest.finalize().into()));
        }
        digest.update(&buffer[..count]);
    }
}

fn move_entry(source: &Path, destination: &Path) -> anyhow::Result<()> {
    fs::rename(source, destination).with_context(|| {
        format!(
            "failed to move {} to {}",
            source.display(),
            destination.display()
        )
    })
}

fn should_skip(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
        return false;
    };
    name == ".git"
        || name == "target"
        || name.starts_with(".rozectl-plan-")
        || name.starts_with(".rozectl-diff-")
}

fn absolute_target(target: &Path) -> anyhow::Result<PathBuf> {
    if target.exists() {
        return target
            .canonicalize()
            .with_context(|| format!("failed to resolve {}", target.display()));
    }
    let absolute = if target.is_absolute() {
        target.to_path_buf()
    } else {
        std::env::current_dir()?.join(target)
    };
    let parent = absolute
        .parent()
        .context("generation target has no parent directory")?;
    fs::create_dir_all(parent).with_context(|| format!("failed to create {}", parent.display()))?;
    let parent = parent
        .canonicalize()
        .with_context(|| format!("failed to resolve {}", parent.display()))?;
    Ok(parent.join(
        absolute
            .file_name()
            .context("generation target must name a project directory")?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_target(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "{name}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("time")
                .as_nanos()
        ))
    }

    #[test]
    fn dropped_plan_leaves_existing_project_unchanged() {
        let target = temp_target("rozectl-plan-rollback");
        fs::create_dir_all(&target).expect("create target");
        fs::write(target.join("owned.txt"), "original").expect("write original");

        let plan = GenerationPlan::prepare(&target, GenerateMode::Update).expect("prepare");
        fs::write(plan.staged().join("owned.txt"), "partial").expect("write staged");
        fs::write(plan.staged().join("new.txt"), "partial").expect("write staged new");
        drop(plan);

        assert_eq!(
            fs::read_to_string(target.join("owned.txt")).expect("read target"),
            "original"
        );
        assert!(!target.join("new.txt").exists());
        fs::remove_dir_all(target).expect("remove target");
    }

    #[test]
    fn update_skips_only_line_ending_changes_to_cargo_inputs() {
        let target = temp_target("rozectl-plan-newlines");
        let paths = [
            "proto/service.proto",
            "src/logic/mod.rs",
            "src/client/mod.rs",
            "src/types/mod.rs",
        ];
        for path in paths {
            fs::create_dir_all(target.join(path).parent().unwrap()).unwrap();
            fs::write(target.join(path), "original\r\n").unwrap();
        }
        for (content, expected) in [
            ("original\n", "original\r\n"),
            ("original", "original"),
            ("changed\n", "changed\n"),
        ] {
            let plan = GenerationPlan::prepare(&target, GenerateMode::Update).unwrap();
            for path in paths {
                fs::write(plan.staged().join(path), content).unwrap();
            }
            plan.commit().unwrap();
            for path in paths {
                assert_eq!(fs::read_to_string(target.join(path)).unwrap(), expected);
            }
        }
        fs::remove_dir_all(target).unwrap();
    }

    #[test]
    fn committed_plan_replaces_project_and_preserves_application_files() {
        let target = temp_target("rozectl-plan-commit");
        fs::create_dir_all(&target).expect("create target");
        fs::write(target.join("application.txt"), "keep").expect("write application");
        fs::write(target.join("generated.txt"), "old").expect("write generated");
        fs::create_dir_all(target.join(".git")).expect("create Git metadata directory");
        fs::write(target.join(".git/HEAD"), "ref: refs/heads/main\n").expect("write Git HEAD");
        fs::create_dir_all(target.join("target")).expect("create build directory");
        fs::write(target.join("target/cached"), "keep").expect("write build cache");
        fs::create_dir_all(target.join("target-assets")).expect("create application assets");
        fs::write(target.join("target-assets/logo.txt"), "keep").expect("write application asset");

        let plan = GenerationPlan::prepare(&target, GenerateMode::Update).expect("prepare");
        fs::write(plan.staged().join("generated.txt"), "new").expect("write staged");
        plan.commit().expect("commit");
        assert_eq!(
            fs::read_to_string(target.join(".git/HEAD")).unwrap(),
            "ref: refs/heads/main\n"
        );
        assert_eq!(
            fs::read_to_string(target.join("target/cached")).unwrap(),
            "keep"
        );

        assert_eq!(
            fs::read_to_string(target.join("application.txt")).expect("read application"),
            "keep"
        );
        assert_eq!(
            fs::read_to_string(target.join("generated.txt")).expect("read generated"),
            "new"
        );
        assert_eq!(
            fs::read_to_string(target.join("target-assets/logo.txt"))
                .expect("read application asset"),
            "keep"
        );
        fs::remove_dir_all(target).expect("remove target");
    }

    #[test]
    fn commit_preserves_worktree_pointer_and_new_unmanaged_files() {
        let directory = tempfile::tempdir().unwrap();
        let target = directory.path().join("worktree");
        fs::create_dir(&target).unwrap();
        let pointer = "gitdir: ../main/.git/worktrees/worktree\n";
        fs::write(target.join(".git"), pointer).unwrap();
        fs::write(target.join("obsolete.rs"), "obsolete").unwrap();

        let plan = GenerationPlan::prepare(&target, GenerateMode::Update).unwrap();
        assert!(GenerationPlan::prepare(&target, GenerateMode::Update).is_err());
        fs::remove_file(plan.staged().join("obsolete.rs")).unwrap();
        fs::write(plan.staged().join("generated.rs"), "new").unwrap();
        fs::write(target.join("notes.md"), "added during generation").unwrap();
        plan.commit().unwrap();

        assert_eq!(fs::read_to_string(target.join(".git")).unwrap(), pointer);
        assert_eq!(
            fs::read_to_string(target.join("notes.md")).unwrap(),
            "added during generation"
        );
        assert_eq!(
            fs::read_to_string(target.join("generated.rs")).unwrap(),
            "new"
        );
        assert!(!target.join("obsolete.rs").exists());
        assert!(GenerationPlan::prepare(&target, GenerateMode::Update).is_ok());
    }

    #[test]
    fn commit_rolls_back_when_a_generated_path_was_edited() {
        let target = tempfile::tempdir().unwrap();
        let first = target.path().join("a.rs");
        let last = target.path().join("z.rs");
        fs::write(&first, "original").unwrap();
        fs::write(&last, "original").unwrap();

        let plan = GenerationPlan::prepare(target.path(), GenerateMode::Update).unwrap();
        fs::write(plan.staged().join("a.rs"), "generated").unwrap();
        fs::write(plan.staged().join("z.rs"), "generated").unwrap();
        fs::write(&last, "user edit").unwrap();

        let error = plan.commit().unwrap_err().to_string();
        assert!(error.contains("z.rs"), "{error}");
        assert_eq!(fs::read_to_string(first).unwrap(), "original");
        assert_eq!(fs::read_to_string(last).unwrap(), "user edit");
    }
}
