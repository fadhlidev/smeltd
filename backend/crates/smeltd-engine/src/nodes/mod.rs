//! Built-in pipeline node types, one file each (config, implementation, tests).
//! [`register`] adds them all to a registry.

pub mod abort_pipeline;
pub mod add_a_checksum;
pub mod add_constants;
pub mod add_sequence;
pub mod add_value_fields_changing_sequence;
pub mod add_xml;
pub mod amqp;
pub mod analytic_query;
mod append;
pub mod append_streams;
pub mod arff_output;
pub mod avro;
pub mod blocking;
pub mod calculator;
pub mod call_db_procedure;
pub mod cdc;
pub mod change_file_encoding;
pub mod check_if_a_column_exists;
pub mod check_if_file_is_locked;
pub mod check_if_webservice_is_available;
pub mod clone_record;
pub mod closure_generator;
pub mod combination_lookup_update;
pub mod concat_fields;
mod constant;
pub mod couchdb_input;
pub mod credit_card_validator;
pub mod csv_file_input;
pub mod data_grid;
pub mod data_validator;
pub mod database_join;
pub mod database_lookup;
mod db_source;
pub mod de_serialize_from_file;
pub mod delay_record;
pub mod delete;
pub mod detect_empty_stream;
pub mod dimension_lookup_update;
pub mod discover_metadata_from_a_text_file;
pub mod dummy;
mod dw_sql;
pub mod dynamic_sql_record;
pub mod elasticsearch_rest_bulk_insert;
pub mod email_messages_input;
pub mod excel_input;
pub mod excel_output;
pub mod execute_a_process;
pub mod execute_record_sql_script;
pub mod execute_sql_script;
pub mod executor;
pub mod extract_to_records;
mod feed;
mod field_value;
pub mod file_exists_step;
pub(crate) mod file_read;
pub(crate) mod file_write;
pub mod filter_records;
pub mod fixed_file_input;
pub mod formula;
pub mod from_result;
pub mod fuzzy_match;
pub mod generate_random_credit_card_numbers;
pub mod generate_random_value;
pub mod generate_records;
pub mod get_data_from_xml;
pub mod get_file_names;
pub mod get_files_from_result;
pub mod get_files_records_count;
pub mod get_records_from_stream;
pub mod get_subfolder_names;
pub mod get_system_info;
pub mod get_table_names;
pub mod get_variables;
pub mod google_analytics_v4;
pub mod group_by;
pub mod gzip_csv_input;
pub mod hierarchical_json_input;
pub mod hierarchical_json_output;
mod http;
pub mod http_client;
pub mod http_post;
pub mod identify_last_record_in_a_stream;
pub mod if_null;
pub mod javascript;
pub mod join_records_cartesian_product;
pub mod json_input;
pub mod json_output;
mod kafka;
pub mod kafka_consumer;
pub mod kafka_producer;
mod keys;
pub mod ldap;
pub mod ldif_input;
pub mod load_file_content_in_memory;
pub mod mail;
pub mod mail_validator;
pub mod merge_join;
pub mod merge_records_diff;
pub mod metadata_structure_of_stream;
pub mod modify_values_from_a_single_record;
pub mod modify_values_from_grouped_records;
pub mod mongodb;
pub mod mqtt;
pub mod multiway_merge_join;
pub mod mysql_bulk_loader;
pub mod null_if;
pub mod number_range;
pub mod output_steps_metrics;
pub mod parquet_input;
pub mod parquet_output;
mod plan_cache;
pub(crate) mod postgres;
pub mod postgresql_bulk_loader;
pub mod prioritize_streams;
pub mod process_files;
pub mod properties_output;
pub mod property_input;
pub mod python_executor;
pub mod query_metadata_from_a_database;
pub mod record_denormaliser;
pub mod record_flattener;
pub mod record_normaliser;
pub mod regex_evaluation;
pub mod replace_in_string;
pub mod reservoir_sampling;
pub mod rest_client_step;
mod route;
pub mod rss_input;
pub mod rss_output;
pub mod run_ssh_commands;
pub mod s3_csv_input;
pub mod s3_file_output;
pub mod salesforce;
pub mod sample_records;
pub mod script_filter;
mod script_node;
pub mod select_values;
pub mod send_message_to_syslog;
pub mod serialize_to_file;
pub mod set_field_value;
pub mod set_field_value_to_a_constant;
pub mod set_files_in_result;
pub mod set_variables;
pub mod sftp_put;
pub mod single_threader;
pub mod socket_reader;
pub mod socket_writer;
pub mod sort;
pub mod sorted_merge;
pub mod split_field_to_records;
pub mod split_fields;
pub mod splunk;
mod spool;
pub mod sql_file_output;
mod sql_write;
mod stamp;
pub mod stream_lookup;
pub mod string_operations;
pub mod strings_cut;
pub mod sub_pipeline;
pub mod switch;
pub mod synchronize_after_merge;
pub mod table_compare;
pub mod table_exists;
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
pub mod univariate_statistics;
pub mod update;
pub mod upsert;
pub mod user_defined_expression;
pub mod value_mapper;
pub mod wait_for_nodes;
pub mod write_to_log;
pub mod xml_input_stream_stax;
pub mod xml_join;
pub mod xml_output;
pub mod yaml_input;
pub mod zip_file;

use crate::registry::Registry;

/// Adds every built-in node type to `r`.
pub(crate) fn register(r: &mut Registry) {
    r.register_node::<abort_pipeline::AbortPipeline>()
        .register_node::<add_a_checksum::AddAChecksum>()
        .register_node::<add_constants::AddConstants>()
        .register_node::<add_sequence::AddSequence>()
        .register_node::<analytic_query::AnalyticQuery>()
        .register_node::<append_streams::AppendStreams>()
        .register_node::<calculator::Calculator>()
        .register_node::<call_db_procedure::CallDbProcedure>()
        .register_node::<clone_record::CloneRecord>()
        .register_node::<combination_lookup_update::CombinationLookupUpdate>()
        .register_node::<concat_fields::ConcatFields>()
        .register_node::<csv_file_input::CsvFileInput>()
        .register_node::<data_grid::DataGrid>()
        .register_node::<data_validator::DataValidator>()
        .register_node::<database_join::DatabaseJoin>()
        .register_node::<database_lookup::DatabaseLookup>()
        .register_node::<delete::Delete>()
        .register_node::<dimension_lookup_update::DimensionLookupUpdate>()
        .register_node::<dummy::Dummy>()
        .register_node::<dynamic_sql_record::DynamicSqlRecord>()
        .register_node::<excel_input::ExcelInput>()
        .register_node::<excel_output::ExcelOutput>()
        .register_node::<execute_record_sql_script::ExecuteRecordSqlScript>()
        .register_node::<execute_sql_script::ExecuteSqlScript>()
        .register_node::<extract_to_records::ExtractToRecords>()
        .register_node::<filter_records::FilterRecords>()
        .register_node::<fixed_file_input::FixedFileInput>()
        .register_node::<formula::Formula>()
        .register_node::<from_result::FromResult>()
        .register_node::<generate_records::GenerateRecords>()
        .register_node::<get_data_from_xml::GetDataFromXml>()
        .register_node::<get_file_names::GetFileNames>()
        .register_node::<get_files_from_result::GetFilesFromResult>()
        .register_node::<get_system_info::GetSystemInfo>()
        .register_node::<get_variables::GetVariables>()
        .register_node::<group_by::GroupBy>()
        .register_node::<hierarchical_json_input::HierarchicalJsonInput>()
        .register_node::<hierarchical_json_output::HierarchicalJsonOutput>()
        .register_node::<http_client::HttpClient>()
        .register_node::<http_post::HttpPost>()
        .register_node::<if_null::IfNull>()
        .register_node::<javascript::JavaScript>()
        .register_node::<join_records_cartesian_product::JoinRecordsCartesianProduct>()
        .register_node::<json_input::JsonInput>()
        .register_node::<json_output::JsonOutput>()
        .register_node::<kafka_consumer::KafkaConsumer>()
        .register_node::<kafka_producer::KafkaProducer>()
        .register_node::<group_by::MemoryGroupBy>()
        .register_node::<merge_join::MergeJoin>()
        .register_node::<merge_records_diff::MergeRecordsDiff>()
        .register_node::<mqtt::MqttConsumer>()
        .register_node::<mqtt::MqttProducer>()
        .register_node::<mysql_bulk_loader::MysqlBulkLoader>()
        .register_node::<cdc::MysqlCdc>()
        .register_node::<cdc::PostgresCdc>()
        .register_node::<null_if::NullIf>()
        .register_node::<number_range::NumberRange>()
        .register_node::<parquet_input::ParquetInput>()
        .register_node::<parquet_output::ParquetOutput>()
        .register_node::<postgresql_bulk_loader::PostgresqlBulkLoader>()
        .register_node::<python_executor::PythonExecutor>()
        .register_node::<record_denormaliser::RecordDenormaliser>()
        .register_node::<record_normaliser::RecordNormaliser>()
        .register_node::<regex_evaluation::RegexEvaluation>()
        .register_node::<replace_in_string::ReplaceInString>()
        .register_node::<rest_client_step::RestClientStep>()
        .register_node::<s3_csv_input::S3CsvInput>()
        .register_node::<s3_file_output::S3FileOutput>()
        .register_node::<select_values::SelectValues>()
        .register_node::<set_files_in_result::SetFilesInResult>()
        .register_node::<set_variables::SetVariables>()
        .register_node::<sort::Sort>()
        .register_node::<sorted_merge::SortedMerge>()
        .register_node::<split_field_to_records::SplitFieldToRecords>()
        .register_node::<split_fields::SplitFields>()
        .register_node::<stream_lookup::StreamLookup>()
        .register_node::<string_operations::StringOperations>()
        .register_node::<sub_pipeline::SubPipeline>()
        .register_node::<executor::PipelineExecutor>()
        .register_node::<blocking::Blocking>()
        .register_node::<wait_for_nodes::WaitForNodes>()
        .register_node::<crate::plugins::WasmNode>()
        .register_node::<identify_last_record_in_a_stream::IdentifyLastRecordInAStream>()
        .register_node::<detect_empty_stream::DetectEmptyStream>()
        .register_node::<executor::WorkflowExecutor>()
        .register_node::<sub_pipeline::SubPipelineInput>()
        .register_node::<sub_pipeline::SubPipelineOutput>()
        .register_node::<sub_pipeline::SubPipelineSimple>()
        .register_node::<switch::Switch>()
        .register_node::<synchronize_after_merge::SynchronizeAfterMerge>()
        .register_node::<template_injection::TemplateInjection>()
        .register_node::<table_compare::TableCompare>()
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
        .register_node::<write_to_log::WriteToLog>()
        .register_node::<xml_output::XmlOutput>()
        .register_node::<discover_metadata_from_a_text_file::DiscoverMetadataFromATextFile>()
        .register_node::<generate_random_credit_card_numbers::GenerateRandomCreditCardNumbers>()
        .register_node::<generate_random_value::GenerateRandomValue>()
        .register_node::<get_files_records_count::GetFilesRecordsCount>()
        .register_node::<get_subfolder_names::GetSubfolderNames>()
        .register_node::<get_table_names::GetTableNames>()
        .register_node::<gzip_csv_input::GzipCsvInput>()
        .register_node::<load_file_content_in_memory::LoadFileContentInMemory>()
        .register_node::<property_input::PropertyInput>()
        .register_node::<xml_input_stream_stax::XmlInputStreamStax>()
        .register_node::<yaml_input::YamlInput>()
        .register_node::<add_value_fields_changing_sequence::AddValueFieldsChangingSequence>()
        .register_node::<add_xml::AddXml>()
        .register_node::<closure_generator::ClosureGenerator>()
        .register_node::<de_serialize_from_file::DeSerializeFromFile>()
        .register_node::<properties_output::PropertiesOutput>()
        .register_node::<record_flattener::RecordFlattener>()
        .register_node::<rss_input::RssInput>()
        .register_node::<rss_output::RssOutput>()
        .register_node::<serialize_to_file::SerializeToFile>()
        .register_node::<set_field_value::SetFieldValue>()
        .register_node::<set_field_value_to_a_constant::SetFieldValueToAConstant>()
        .register_node::<sql_file_output::SqlFileOutput>()
        .register_node::<strings_cut::StringsCut>()
        .register_node::<change_file_encoding::ChangeFileEncoding>()
        .register_node::<check_if_a_column_exists::CheckIfAColumnExists>()
        .register_node::<check_if_webservice_is_available::CheckIfWebserviceIsAvailable>()
        .register_node::<credit_card_validator::CreditCardValidator>()
        .register_node::<delay_record::DelayRecord>()
        .register_node::<execute_a_process::ExecuteAProcess>()
        .register_node::<file_exists_step::FileExistsStep>()
        .register_node::<fuzzy_match::FuzzyMatch>()
        .register_node::<mail_validator::MailValidatorNode>()
        .register_node::<metadata_structure_of_stream::MetadataStructureOfStream>()
        .register_node::<process_files::ProcessFiles>()
        .register_node::<reservoir_sampling::ReservoirSampling>()
        .register_node::<sample_records::SampleRecords>()
        .register_node::<table_exists::TableExistsNode>()
        .register_node::<univariate_statistics::UnivariateStatistics>()
        .register_node::<arff_output::ArffOutput>()
        .register_node::<check_if_file_is_locked::CheckIfFileIsLocked>()
        .register_node::<prioritize_streams::PrioritizeStreams>()
        .register_node::<query_metadata_from_a_database::QueryMetadataFromADatabase>()
        .register_node::<script_filter::ScriptFilter>()
        .register_node::<send_message_to_syslog::SendMessageToSyslog>()
        .register_node::<socket_reader::SocketReader>()
        .register_node::<socket_writer::SocketWriter>()
        .register_node::<xml_join::XmlJoin>()
        .register_node::<amqp::AmqpConsumer>()
        .register_node::<amqp::AmqpProducer>()
        .register_node::<avro::AvroInput>()
        .register_node::<avro::AvroOutput>()
        .register_node::<couchdb_input::CouchdbInput>()
        .register_node::<elasticsearch_rest_bulk_insert::ElasticsearchRestBulkInsert>()
        .register_node::<mongodb::MongodbExecute>()
        .register_node::<mongodb::MongodbInput>()
        .register_node::<mongodb::MongodbOutput>()
        .register_node::<ldap::LdapInput>()
        .register_node::<ldap::LdapOutput>()
        .register_node::<ldif_input::LdifInput>()
        .register_node::<mail::MailNode>()
        .register_node::<run_ssh_commands::RunSshCommands>()
        .register_node::<sftp_put::SftpPut>()
        .register_node::<google_analytics_v4::GoogleAnalyticsV4>()
        .register_node::<salesforce::SalesforceBulkOperation>()
        .register_node::<salesforce::SalesforceDelete>()
        .register_node::<salesforce::SalesforceInput>()
        .register_node::<salesforce::SalesforceInsert>()
        .register_node::<salesforce::SalesforceUpdate>()
        .register_node::<salesforce::SalesforceUpsert>()
        .register_node::<splunk::SplunkInput>()
        .register_node::<splunk::SplunkOutput>()
        .register_node::<email_messages_input::EmailMessagesInput>()
        .register_node::<get_records_from_stream::GetRecordsFromStream>()
        .register_node::<modify_values_from_a_single_record::ModifyValuesFromASingleRecord>()
        .register_node::<modify_values_from_grouped_records::ModifyValuesFromGroupedRecords>()
        .register_node::<multiway_merge_join::MultiwayMergeJoin>()
        .register_node::<output_steps_metrics::OutputStepsMetrics>()
        .register_node::<single_threader::SingleThreader>()
        .register_node::<user_defined_expression::UserDefinedExpression>()
        .register_node::<zip_file::ZipFile>();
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
            streams: Vec::new(),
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
#[cfg(test)]
mod phase3_e2e_tests;
