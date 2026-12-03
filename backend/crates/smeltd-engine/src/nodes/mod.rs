//! Built-in pipeline node types, one file each (config, implementation, tests).
//! [`register`] adds them all to a registry.

pub mod abort_pipeline;
pub mod add_a_checksum;
pub mod add_constants;
pub mod add_sequence;
mod append;
pub mod append_streams;
pub mod blocking;
pub mod calculator;
pub mod concat_fields;
mod constant;
pub mod csv_file_input;
pub mod data_grid;
pub mod database_lookup;
mod db_source;
pub mod delete;
pub mod detect_empty_stream;
pub mod dummy;
pub mod excel_input;
pub mod excel_output;
pub mod execute_sql_script;
pub mod executor;
mod feed;
mod field_value;
pub(crate) mod file_read;
mod file_write;
pub mod filter_records;
pub mod formula;
pub mod from_result;
pub mod generate_records;
pub mod get_files_from_result;
pub mod get_system_info;
pub mod get_variables;
pub mod group_by;
pub mod identify_last_record_in_a_stream;
pub mod if_null;
pub mod join_records_cartesian_product;
pub mod json_input;
pub mod json_output;
mod keys;
pub mod merge_join;
pub mod merge_records_diff;
pub mod null_if;
pub mod number_range;
mod plan_cache;
pub(crate) mod postgres;
pub mod record_denormaliser;
pub mod record_normaliser;
pub mod replace_in_string;
mod route;
pub mod select_values;
pub mod set_files_in_result;
pub mod set_variables;
pub mod sort;
pub mod split_field_to_records;
pub mod split_fields;
mod spool;
mod sql_write;
mod stamp;
pub mod stream_lookup;
pub mod string_operations;
pub mod sub_pipeline;
pub mod switch;
pub mod table_input;
pub mod table_output;
pub mod template_injection;
#[cfg(test)]
pub(crate) mod testservers;
pub mod text_file_input;
pub mod text_file_output;
mod text_rewrite;
pub mod to_result;
pub mod unique_rows;
pub mod update;
pub mod upsert;
pub mod value_mapper;
pub mod wait_for_nodes;
pub mod write_to_log;

use crate::registry::Registry;

/// Adds every built-in node type to `r`.
pub(crate) fn register(r: &mut Registry) {
    r.register_node::<abort_pipeline::AbortPipeline>()
        .register_node::<add_a_checksum::AddAChecksum>()
        .register_node::<add_constants::AddConstants>()
        .register_node::<add_sequence::AddSequence>()
        .register_node::<append_streams::AppendStreams>()
        .register_node::<calculator::Calculator>()
        .register_node::<concat_fields::ConcatFields>()
        .register_node::<csv_file_input::CsvFileInput>()
        .register_node::<data_grid::DataGrid>()
        .register_node::<database_lookup::DatabaseLookup>()
        .register_node::<delete::Delete>()
        .register_node::<dummy::Dummy>()
        .register_node::<excel_input::ExcelInput>()
        .register_node::<excel_output::ExcelOutput>()
        .register_node::<execute_sql_script::ExecuteSqlScript>()
        .register_node::<filter_records::FilterRecords>()
        .register_node::<formula::Formula>()
        .register_node::<from_result::FromResult>()
        .register_node::<generate_records::GenerateRecords>()
        .register_node::<get_files_from_result::GetFilesFromResult>()
        .register_node::<get_system_info::GetSystemInfo>()
        .register_node::<get_variables::GetVariables>()
        .register_node::<group_by::GroupBy>()
        .register_node::<if_null::IfNull>()
        .register_node::<join_records_cartesian_product::JoinRecordsCartesianProduct>()
        .register_node::<json_input::JsonInput>()
        .register_node::<json_output::JsonOutput>()
        .register_node::<group_by::MemoryGroupBy>()
        .register_node::<merge_join::MergeJoin>()
        .register_node::<merge_records_diff::MergeRecordsDiff>()
        .register_node::<null_if::NullIf>()
        .register_node::<number_range::NumberRange>()
        .register_node::<record_denormaliser::RecordDenormaliser>()
        .register_node::<record_normaliser::RecordNormaliser>()
        .register_node::<replace_in_string::ReplaceInString>()
        .register_node::<select_values::SelectValues>()
        .register_node::<set_files_in_result::SetFilesInResult>()
        .register_node::<set_variables::SetVariables>()
        .register_node::<sort::Sort>()
        .register_node::<split_field_to_records::SplitFieldToRecords>()
        .register_node::<split_fields::SplitFields>()
        .register_node::<stream_lookup::StreamLookup>()
        .register_node::<string_operations::StringOperations>()
        .register_node::<sub_pipeline::SubPipeline>()
        .register_node::<executor::PipelineExecutor>()
        .register_node::<blocking::Blocking>()
        .register_node::<wait_for_nodes::WaitForNodes>()
        .register_node::<identify_last_record_in_a_stream::IdentifyLastRecordInAStream>()
        .register_node::<detect_empty_stream::DetectEmptyStream>()
        .register_node::<executor::WorkflowExecutor>()
        .register_node::<sub_pipeline::SubPipelineInput>()
        .register_node::<sub_pipeline::SubPipelineOutput>()
        .register_node::<sub_pipeline::SubPipelineSimple>()
        .register_node::<switch::Switch>()
        .register_node::<template_injection::TemplateInjection>()
        .register_node::<table_input::TableInput>()
        .register_node::<table_output::TableOutput>()
        .register_node::<text_file_input::TextFileInput>()
        .register_node::<text_file_output::TextFileOutput>()
        .register_node::<to_result::ToResult>()
        .register_node::<unique_rows::UniqueRowsHash>()
        .register_node::<unique_rows::UniqueRowsSorted>()
        .register_node::<update::Update>()
        .register_node::<upsert::Upsert>()
        .register_node::<value_mapper::ValueMapper>()
        .register_node::<write_to_log::WriteToLog>();
}

/// Helpers shared by node tests: build configs, run a node on given batches.
#[cfg(test)]
pub(crate) mod testing {
    use std::sync::Arc;

    use arrow_array::RecordBatch;
    use async_channel::Receiver;
    use serde::de::DeserializeOwned;
    use smeltd_core::Diagnostic;
    use smeltd_spec::Movement;

    use crate::pipeline::{InfoInputs, Input, Node, NodeIo, Output, Stats};

    /// Reads a config struct from JSON, panicking on bad fixtures.
    pub fn config<C: DeserializeOwned>(v: serde_json::Value) -> C {
        serde_json::from_value(v).expect("fixture config")
    }

    /// Node io whose output feeds the returned receiver. `input` is the
    /// receiver the node reads from, if any.
    pub fn io(input: Option<Receiver<RecordBatch>>) -> (NodeIo, Receiver<RecordBatch>) {
        let stats = Arc::new(Stats::default());
        let (tx, rx) = async_channel::bounded(1024);
        let mut output = Output::new(Movement::Copy, stats.clone());
        output.connect(None, tx);
        let io = NodeIo {
            step: "test".into(),
            input: Input::new(input, stats.clone()),
            info: InfoInputs::new(Vec::new(), stats),
            output,
            result: Arc::default(),
            vars: Arc::default(),
            env: Arc::default(),
        };
        (io, rx)
    }

    /// Runs `node` with `input` as its incoming batches and returns what it sent.
    /// With no input batches the node runs as a source.
    pub async fn collect(
        node: Box<dyn Node>,
        input: Vec<RecordBatch>,
    ) -> Result<Vec<RecordBatch>, Diagnostic> {
        let rx = (!input.is_empty()).then(|| {
            let (tx, rx) = async_channel::bounded(input.len());
            for b in input {
                tx.try_send(b).expect("capacity fits");
            }
            rx
        });
        let (io, out) = io(rx);
        node.run(io).await?;
        let mut batches = Vec::new();
        while let Ok(b) = out.try_recv() {
            batches.push(b);
        }
        Ok(batches)
    }

    /// Runs `node` on `input` twice, then on `input` with an extra field
    /// appended, and checks the node handles all three alike: the second
    /// batch reuses the plan built for the first, the third (new fields)
    /// gets a fresh one. The output of the third, without the extra field,
    /// must equal the first.
    pub async fn replans(node: Box<dyn Node>, input: RecordBatch) {
        use arrow_array::{ArrayRef, Int64Array};
        use arrow_schema::{DataType, Field, Schema};

        let mut fields: Vec<Field> = input
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        fields.push(Field::new("zz_extra", DataType::Int64, true));
        let mut columns = input.columns().to_vec();
        columns.push(Arc::new(Int64Array::from(vec![Some(0); input.num_rows()])) as ArrayRef);
        let wider =
            RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("wider batch");
        let out = collect(node, vec![input.clone(), input, wider])
            .await
            .expect("runs");
        assert_eq!(out.len(), 3, "one output batch per input batch");
        assert_eq!(out[0], out[1], "same fields, same result");
        let extra = out[2]
            .schema()
            .index_of("zz_extra")
            .expect("extra field kept");
        let mut third = out[2].clone();
        third.remove_column(extra);
        assert_eq!(third, out[0], "new fields, same result for the old ones");
    }
}

#[cfg(test)]
mod conservation;
#[cfg(test)]
mod db_e2e_tests;
#[cfg(test)]
mod e2e_tests;
#[cfg(test)]
mod file_e2e_tests;
#[cfg(test)]
mod order_e2e_tests;
