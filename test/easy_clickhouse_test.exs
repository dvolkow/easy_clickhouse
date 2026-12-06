defmodule EasyClickhouseTest do
  use ExUnit.Case, async: false
  doctest EasyClickhouse

  @test_table "test_easych_#{System.os_time(:second)}" |> String.to_atom()

  test "create table" do
    start_supervised!({EasyClickhouse.Supervisor, tables: []})
    pid = EasyClickhouse.ChServer.conn()

    create_sql = ~s"""
    CREATE TABLE #{@test_table}
    (
      timestamp           DateTime,
      user_id             UInt32,
      name                String,
      request_time        Float32,
      score               Int16,
      event_type          LowCardinality(String)
    )
    ENGINE = MergeTree
    ORDER BY timestamp
    SETTINGS index_granularity = 8192;
    """

    {:ok, _} = Ch.query(pid, create_sql)
  end

  test "test table exist" do
    start_supervised!(
      {EasyClickhouse.Supervisor,
       tables: [
         {:default, @test_table, 10_000}
       ]}
    )

    pid = EasyClickhouse.ChServer.conn()
    {:ok, %Ch.Result{rows: [[0]]}} = Ch.query(pid, "SELECT count() FROM #{@test_table}")
  end

  test "insert valid data" do
    {:ok, _pid} =
      start_supervised(
        {EasyClickhouse.Supervisor,
         tables: [
           {:default, @test_table, 100}
         ]}
      )

    pid = EasyClickhouse.ChServer.conn()

    [
      DateTime.utc_now(),
      42,
      "Daniel",
      0.01,
      100,
      "login"
    ]
    |> EasyClickhouse.enqueue(:default, @test_table)

    [names: _, types: _] = EasyClickhouse.table_opts(:default, @test_table)

    Process.sleep(1_000)

    {:ok, %Ch.Result{rows: [[1]]}} = Ch.query(pid, "SELECT count() FROM #{@test_table}")
  end

  test "insert invalid data" do
    {:ok, _pid} =
      start_supervised(
        {EasyClickhouse.Supervisor,
         tables: [
           {:default, @test_table, 100}
         ]}
      )

    pid = EasyClickhouse.ChServer.conn()

    [
      DateTime.utc_now(),
      -42,
      "Daniel",
      0.01,
      100,
      "login"
    ]
    |> EasyClickhouse.enqueue(:default, @test_table)

    [names: _names, types: _types] = EasyClickhouse.table_opts(:default, @test_table)

    Process.sleep(1_000)

    {:ok, %Ch.Result{rows: [[1]]}} = Ch.query(pid, "SELECT count() FROM #{@test_table}")

    {_ts, [[_, -42, _, _, _, _]], %ArgumentError{message: _}} =
      EasyClickhouse.Telemetry.fetch_last_error(:default, @test_table)
  end

  test "drop test table" do
    start_supervised!({EasyClickhouse.Supervisor, tables: []})
    pid = EasyClickhouse.ChServer.conn()
    {:ok, _res} = Ch.query(pid, "DROP TABLE #{@test_table}")
  end
end
