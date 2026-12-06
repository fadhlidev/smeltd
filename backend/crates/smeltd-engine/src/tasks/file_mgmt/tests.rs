//! Unit tests for file management workflow tasks.

use serde_json::json;
use smeltd_spec::Definition;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::report::RunStatus;
use crate::tasks::testing::{context, error, project, run};
use crate::{Registry, run_with};

/// Config validation catches blank paths, missing destinations, and invalid bounds.
#[test]
fn checks_configs() {
    assert_eq!(error::<CreateFolder>(json!({ "folder": "" })).1, "folder");
    assert_eq!(error::<CreateFile>(json!({ "file": " " })).1, "file");
    assert_eq!(error::<DeleteFile>(json!({ "file": "" })).1, "file");
    assert_eq!(error::<DeleteFiles>(json!({ "paths": [] })).1, "paths");
    assert_eq!(
        error::<DeleteFolders>(json!({ "folders": [] })).1,
        "folders"
    );
    assert_eq!(
        error::<WriteToFile>(json!({ "file": "a", "content": "x", "encoding": "bogus" })).1,
        "encoding"
    );
    assert_eq!(
        error::<CopyFiles>(json!({ "source": "a", "destination": "" })).1,
        "destination"
    );
    assert_eq!(
        error::<MoveFiles>(json!({ "source": "", "destination": "b" })).1,
        "source"
    );
    assert_eq!(
        error::<AddFilenamesToResult>(json!({ "paths": [] })).1,
        "paths"
    );
    assert_eq!(
        error::<ProcessResultFilenames>(json!({ "action": "copy" })).1,
        "destination"
    );
    assert_eq!(
        error::<WaitForFile>(json!({ "file": "a", "check_cycle_time_ms": 0 })).1,
        "check_cycle_time_ms"
    );
    assert_eq!(
        error::<ZipFileTask>(
            json!({ "source": "a", "target_file": "b.zip", "compression_level": 10 })
        )
        .1,
        "compression_level"
    );
    assert_eq!(
        error::<UnzipFile>(json!({ "source_file": "", "target_folder": "out" })).1,
        "source_file"
    );
}

/// Exercises create/write/copy/move/zip/unzip/wait/delete lifecycle on local files.
#[tokio::test]
async fn exercises_file_management_lifecycle() {
    let dir = project("file_mgmt", &[]);

    // 1. create_a_folder & write_to_file & create_file
    assert_eq!(
        run(&dir, "{ id: t, type: create_a_folder, folder: work/sub }")
            .await
            .status,
        RunStatus::Succeeded
    );
    assert!(dir.join("work/sub").is_dir());

    assert_eq!(
        run(
            &dir,
            "{ id: t, type: write_to_file, file: work/a.txt, content: 'hello' }"
        )
        .await
        .status,
        RunStatus::Succeeded
    );
    assert_eq!(
        run(
            &dir,
            "{ id: t, type: write_to_file, file: work/a.txt, content: ' world', append: true }"
        )
        .await
        .status,
        RunStatus::Succeeded
    );
    assert_eq!(
        std::fs::read_to_string(dir.join("work/a.txt")).expect("read"),
        "hello world"
    );

    assert_eq!(
        run(&dir, "{ id: t, type: create_file, file: work/empty.flag }")
            .await
            .status,
        RunStatus::Succeeded
    );
    assert!(dir.join("work/empty.flag").is_file());

    // 2. wait_for_file (present succeeds, missing times out)
    assert_eq!(
        run(
            &dir,
            "{ id: t, type: wait_for_file, file: work/empty.flag, check_cycle_time_ms: 10, max_timeout_ms: 50 }"
        )
        .await
        .status,
        RunStatus::Succeeded
    );
    assert_eq!(
        run(
            &dir,
            "{ id: t, type: wait_for_file, file: work/nope.flag, check_cycle_time_ms: 10, max_timeout_ms: 20 }"
        )
        .await
        .status,
        RunStatus::Failed
    );

    // 3. copy_files & move_files
    assert_eq!(
        run(
            &dir,
            "{ id: t, type: copy_files, source: 'work/*.txt', destination: copied }"
        )
        .await
        .status,
        RunStatus::Succeeded
    );
    assert!(dir.join("copied/a.txt").is_file());

    assert_eq!(
        run(
            &dir,
            "{ id: t, type: move_files, source: 'copied/*.txt', destination: moved }"
        )
        .await
        .status,
        RunStatus::Succeeded
    );
    assert!(!dir.join("copied/a.txt").exists());
    assert!(dir.join("moved/a.txt").is_file());

    // 4. zip_file & unzip_file
    assert_eq!(
        run(
            &dir,
            "{ id: t, type: zip_file, source: 'moved/*.txt', target_file: out/pack.zip }"
        )
        .await
        .status,
        RunStatus::Succeeded
    );
    assert_eq!(
        run(
            &dir,
            "{ id: t, type: unzip_file, source_file: out/pack.zip, target_folder: unpacked }"
        )
        .await
        .status,
        RunStatus::Succeeded
    );
    assert_eq!(
        std::fs::read_to_string(dir.join("unpacked/a.txt")).expect("unzipped"),
        "hello world"
    );

    // 5. add_filenames_to_result -> process_result_filenames (copy)
    let def = Definition::parse(
        "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks:\n\
         - { id: s, type: start }\n\
         - { id: add, type: add_filenames_to_result, paths: ['unpacked/*.txt'] }\n\
         - { id: proc, type: process_result_filenames, action: copy, destination: res_copy }\n\
         edges:\n\
         - { from: s, to: add }\n\
         - { from: add, to: proc }\n",
    )
    .expect("wf");
    let r = run_with(
        &Registry::builtin(),
        &def,
        &context(&dir),
        &CancellationToken::new(),
    )
    .await
    .expect("run");
    assert_eq!(r.status, RunStatus::Succeeded);
    assert!(dir.join("res_copy/a.txt").is_file());

    // 6. delete_file, delete_files, delete_folders
    assert_eq!(
        run(&dir, "{ id: t, type: delete_file, file: work/empty.flag }")
            .await
            .status,
        RunStatus::Succeeded
    );
    assert!(!dir.join("work/empty.flag").exists());
    assert_eq!(
        run(
            &dir,
            "{ id: t, type: delete_files, paths: ['res_copy/*.txt'] }"
        )
        .await
        .status,
        RunStatus::Succeeded
    );
    assert!(!dir.join("res_copy/a.txt").exists());
    assert_eq!(
        run(&dir, "{ id: t, type: delete_folders, folders: [work, copied, moved, out, unpacked, res_copy] }")
            .await
            .status,
        RunStatus::Succeeded
    );
    assert!(!dir.join("work").exists());
    let _ = std::fs::remove_dir_all(&dir);
}
