from backend.parser.log_parser import parse_line_dict, parse_logs
from backend.preprocessing.log_processor import process_logs


def test_loghub_hdfs_style_line_is_structured():
    logs = parse_logs('081109 203615 11 INFO dfs.DataNode$PacketResponder: PacketResponder 1 for block blk_1 terminating')

    assert len(logs) == 1
    assert logs[0]['timestamp'] == '081109 203615'
    assert logs[0]['log_level'] == 'INFO'
    assert 'PacketResponder' in logs[0]['message']
    assert logs[0]['raw'].endswith('terminating')


def test_loghub_bgl_style_line_extracts_embedded_timestamp_and_level():
    logs = parse_logs(
        'KERNTERM 1130529580 2005.10.28 R63-M1-NF-C:J15-U11 2005-10-28-12.59.40.203147 R63-M1-NF-C:J15-U11 RAS KERNEL FATAL rts: kernel terminated'
    )

    assert len(logs) == 1
    assert logs[0]['timestamp'] == '2005.10.28 2005-10-28-12.59.40.203147'
    assert logs[0]['log_level'] == 'ERROR'
    assert logs[0]['dataset_label'] == 1


def test_json_and_csv_messages_are_processed_consistently():
    content = '\n'.join([
        '{"time":"2024-01-01T12:00:00Z","severity":"ERROR","logger":"api","event":"timeout"}',
        '2024-01-01 12:00:01,worker,WARN,"queue depth exceeded, retrying"',
    ])

    processed = process_logs(parse_logs(content))

    assert len(processed) == 2
    assert processed[0]['service'] == 'api'
    assert processed[0]['log_level'] == 'ERROR'
    assert processed[0]['cleaned_message'] == 'error timeout'
    assert processed[1]['cleaned_message'] == 'warn queue depth exceeded retrying'


def test_apache_line_remains_supported():
    logs = parse_logs('127.0.0.1 - - [10/Oct/2000:13:55:36 -0700] "GET /health HTTP/1.1" 500 10')

    assert logs[0]['log_type'] == 'apache_nginx'
    assert logs[0]['ip_address'] == '127.0.0.1'
    assert logs[0]['status_code'] == '500'
    assert logs[0]['log_level'] == 'ERROR'


def test_parse_logs_does_not_read_files_by_default(tmp_path):
    secret_file = tmp_path / 'secret.log'
    secret_file.write_text('2026-01-01 00:00:00 ERROR leaked secret line\n', encoding='utf-8')

    # Default allow_file=False must treat path string as a plain log line, not open the file
    logs = parse_logs(str(secret_file))
    assert len(logs) == 1
    assert logs[0]['message'] == str(secret_file)
    assert 'leaked secret line' not in logs[0]['message']

    # Opt-in allow_file=True reads the file
    from_file = parse_logs(str(secret_file), allow_file=True)
    assert len(from_file) == 1
    assert from_file[0]['message'] == 'leaked secret line'


def test_parse_line_dict_assigns_unique_live_ids():
    first = parse_line_dict('2026-01-01 00:00:00 INFO user logged in', seq=1)
    second = parse_line_dict('2026-01-01 00:00:01 ERROR connection refused', seq=2)
    empty = parse_line_dict('   ', seq=3)

    assert first is not None and first['id'] == 'live-1'
    assert second is not None and second['id'] == 'live-2'
    assert first['id'] != second['id']
    assert empty is None