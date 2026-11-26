//! Tests of importing whole uploads.

use zip::CompressionMethod;

use super::*;
use crate::upload::tests::zip_of;

/// A pipeline with a database connection named `conn` at `host`.
fn pipeline_with(conn: &str, host: &str) -> String {
    format!(
        "<transformation><connection><name>{conn}</name><type>POSTGRESQL</type>\
         <server>{host}</server><database>d</database></connection>\
         <step><name>a</name><type>Dummy</type></step></transformation>"
    )
}

/// A workflow running the pipeline `ktr` and the workflow `kjb`.
fn workflow_running(ktr: &str, kjb: &str) -> String {
    format!(
        "<job><name>Main</name><entries>\
         <entry><name>Start</name><type>SPECIAL</type><start>Y</start></entry>\
         <entry><name>p</name><type>TRANS</type><filename>{ktr}</filename></entry>\
         <entry><name>w</name><type>JOB</type><filename>{kjb}</filename></entry>\
         </entries><hops>\
         <hop><from>Start</from><to>p</to><enabled>Y</enabled><unconditional>Y</unconditional></hop>\
         <hop><from>p</from><to>w</to><enabled>Y</enabled><evaluation>Y</evaluation></hop>\
         </hops></job>"
    )
}

/// Paths of the files of `i`.
fn paths_of(i: &Import) -> Vec<&str> {
    i.files.iter().map(|f| f.path.as_str()).collect()
}

/// Content of the file at `path`.
fn content<'a>(i: &'a Import, path: &str) -> &'a str {
    &i.files.iter().find(|f| f.path == path).expect(path).content
}

/// Several sources: references resolve, the same connection comes out once.
#[test]
fn imports_and_links() {
    let sources = vec![
        Source::new(
            "main.kjb",
            workflow_running(
                "${Internal.Entry.Current.Directory}/etl/Load.ktr",
                "Sub.kjb",
            ),
        ),
        Source::new("etl/Load.ktr", pipeline_with("db", "h")),
        Source::new("other/Load2.ktr", pipeline_with("db", "h")),
        Source::new("Sub.kjb", "<job/>"),
    ];
    let i = import(sources, Limits::default()).expect("import");
    assert_eq!(
        paths_of(&i),
        [
            "main.workflow.yaml",
            "etl/load.pipeline.yaml",
            "other/load2.pipeline.yaml",
            "sub.workflow.yaml",
            "connections/db.yaml"
        ]
    );
    let main = content(&i, "main.workflow.yaml");
    assert!(main.contains("pipeline: etl/load.pipeline.yaml"), "{main}");
    assert!(main.contains("workflow: sub.workflow.yaml"), "{main}");
    assert_eq!(
        i.report.count(Code::UnresolvedReference),
        0,
        "{:?}",
        i.report
    );
}

/// References that miss by folder are pointed at the one file of that
/// name; the rest are reported.
#[test]
fn resolves_by_name() {
    let sources = vec![
        Source::new(
            "jobs/main.kjb",
            workflow_running("/old/Load.ktr", "gone.kjb"),
        ),
        Source::new("etl/Load.ktr", "<transformation/>"),
    ];
    let i = import(sources, Limits::default()).expect("import");
    let main = content(&i, "jobs/main.workflow.yaml");
    assert!(
        main.contains("pipeline: ../etl/load.pipeline.yaml"),
        "{main}"
    );
    let unresolved: Vec<_> = i
        .report
        .entries()
        .iter()
        .filter(|e| e.code == Code::UnresolvedReference)
        .map(|e| (e.id.as_deref(), e.message.as_str()))
        .collect();
    assert_eq!(
        unresolved,
        [(
            Some("w"),
            "gone.workflow.yaml is not part of this import. Import it too, or fix the path."
        )]
    );
    let changed = i
        .report
        .entries()
        .iter()
        .find(|e| e.code == Code::ChangedSetting && e.id.as_deref() == Some("p"))
        .expect("changed");
    assert_eq!(
        changed.detail.as_deref(),
        Some("was /old/load.pipeline.yaml")
    );
}

/// Several outputs of the wanted name: nothing is guessed. Variable paths
/// are left alone.
#[test]
fn ambiguous_and_variable_names() {
    let sources = vec![
        Source::new("main.kjb", workflow_running("x/Load.ktr", "${SUB}.kjb")),
        Source::new("a/Load.ktr", "<transformation/>"),
        Source::new("b/Load.ktr", "<transformation/>"),
    ];
    let i = import(sources, Limits::default()).expect("import");
    let main = content(&i, "main.workflow.yaml");
    assert!(main.contains("pipeline: x/load.pipeline.yaml"), "{main}");
    assert!(main.contains("workflow: ${SUB}.workflow.yaml"), "{main}");
    assert_eq!(i.report.count(Code::UnresolvedReference), 1);
}

/// Connections that differ keep the first and warn; outputs that clash
/// keep the first source.
#[test]
fn conflicts() {
    let sources = vec![
        Source::new("a.ktr", pipeline_with("db", "one")),
        Source::new("b.ktr", pipeline_with("db", "two")),
        Source::new("x/A.ktr", "<transformation/>"),
        Source::new("x/a.ktr", "<transformation/>"),
    ];
    let i = import(sources, Limits::default()).expect("import");
    assert!(content(&i, "connections/db.yaml").contains("host: one"));
    let skipped: Vec<_> = i
        .report
        .entries()
        .iter()
        .filter(|e| e.code == Code::Skipped)
        .map(|e| e.source.as_str())
        .collect();
    assert_eq!(skipped, ["x/a.ktr", "b.ktr"]);
    assert_eq!(paths_of(&i).len(), 4);
}

/// Unreadable files are reported, the rest still imports; when nothing
/// imports the first error comes back.
#[test]
fn unreadable_files() {
    let sources = vec![
        Source::new("bad.ktr", "<transformation>"),
        Source::new("ok.ktr", "<transformation/>"),
    ];
    let i = import(sources, Limits::default()).expect("import");
    assert_eq!(paths_of(&i), ["ok.pipeline.yaml"]);
    let e = &i.report.entries()[0];
    assert_eq!(
        (e.level, e.code, e.source.as_str()),
        (Level::Error, Code::Skipped, "bad.ktr")
    );
    assert!(
        e.message
            .starts_with("Not imported: bad.ktr is not valid XML")
    );
    assert!(e.detail.is_some());
    let e = import(vec![Source::new("bad.kjb", "<x/>")], Limits::default()).expect_err("all bad");
    assert!(matches!(e, ImportError::WrongRoot { .. }));
}

/// An upload with nothing to import, and an empty upload, fail.
#[test]
fn empty_uploads() {
    let zip = zip_of(&[("readme.txt", b"hi")], CompressionMethod::Stored);
    let e = import(vec![Source::new("u.zip", zip)], Limits::default()).expect_err("empty");
    assert!(
        matches!(&e, ImportError::Empty { file } if file == "u.zip"),
        "{e:?}"
    );
    let e = import(Vec::new(), Limits::default()).expect_err("empty");
    assert!(matches!(&e, ImportError::Empty { file } if file == "upload"));
    let e = import(vec![Source::new("a.txt", "")], Limits::default()).expect_err("kind");
    assert!(matches!(e, ImportError::UnknownKind { .. }));
}
