"""
Tests for method-aws-serverless-data-pipeline-poc/src/pipeline.py
Covers: SQSQueue, DynamoDBTable, LambdaFunction, StepFunctionsStateMachine
"""
import pytest
from pipeline import (
    SQSMessage, DLQMessage, DynamoItem, LambdaResult, StepDefinition,
    ExecutionRecord, SQSQueue, DynamoDBTable, LambdaFunction,
    StepFunctionsStateMachine,
    MessageStatus, StepState, ExecutionStatus, DynamoKeyType,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def dlq():
    return SQSQueue("health-data-dlq")

@pytest.fixture
def queue(dlq):
    return SQSQueue("health-data-queue", max_receive_count=3, dlq=dlq)

@pytest.fixture
def table():
    return DynamoDBTable("health-participants")

@pytest.fixture
def table_with_gsi():
    t = DynamoDBTable("health-participants")
    t.add_gsi("by-study")
    return t


# ---------------------------------------------------------------------------
# SQSMessage
# ---------------------------------------------------------------------------

class TestSQSMessage:
    def test_message_has_unique_id(self):
        m1 = SQSMessage(body={"event": "admission"})
        m2 = SQSMessage(body={"event": "discharge"})
        assert m1.message_id != m2.message_id

    def test_to_lambda_event_structure(self):
        msg = SQSMessage(body={"participant_id": "P001", "event": "enrollment"})
        event = msg.to_lambda_event()
        assert "Records" in event
        assert len(event["Records"]) == 1
        record = event["Records"][0]
        assert record["eventSource"] == "aws:sqs"
        import json
        body = json.loads(record["body"])
        assert body["participant_id"] == "P001"

    def test_receipt_handle_is_deterministic_per_message(self):
        msg = SQSMessage(body={"x": 1})
        assert len(msg.receipt_handle) == 32  # MD5 hex

    def test_attributes_default_empty(self):
        msg = SQSMessage(body={})
        assert msg.attributes == {}


# ---------------------------------------------------------------------------
# SQSQueue
# ---------------------------------------------------------------------------

class TestSQSQueue:
    def test_send_and_receive(self, queue):
        queue.send_message({"participant_id": "P001"})
        messages = queue.receive_messages()
        assert len(messages) == 1
        assert messages[0].body["participant_id"] == "P001"

    def test_receive_increments_receive_count(self, queue):
        queue.send_message({"x": 1})
        msgs = queue.receive_messages()
        assert msgs[0].receive_count == 1

    def test_delete_message_removes_from_queue(self, queue):
        queue.send_message({"x": 1})
        msgs = queue.receive_messages()
        result = queue.delete_message(msgs[0].receipt_handle)
        assert result is True
        assert queue.approximate_number_of_messages() == 0

    def test_approximate_number_of_messages(self, queue):
        for i in range(5):
            queue.send_message({"i": i})
        assert queue.approximate_number_of_messages() == 5

    def test_receive_respects_max_messages(self, queue):
        for i in range(10):
            queue.send_message({"i": i})
        msgs = queue.receive_messages(max_messages=3)
        assert len(msgs) == 3

    def test_nack_returns_to_visible(self, queue):
        queue.send_message({"x": 1})
        msgs = queue.receive_messages()
        mid = msgs[0].message_id
        queue.nack_message(mid)
        # Message should still be in queue but not inflight
        assert queue.approximate_number_of_messages() == 1

    def test_nack_moves_to_dlq_after_max_receive(self, queue, dlq):
        queue.send_message({"x": 1})
        # Receive 3 times (max_receive_count=3)
        for _ in range(3):
            msgs = queue.receive_messages()
            queue.nack_message(msgs[0].message_id, reason="processing error")
        assert queue.dlq_message_count() == 1
        assert dlq.approximate_number_of_messages() == 1

    def test_purge_clears_all_messages(self, queue):
        for i in range(5):
            queue.send_message({"i": i})
        count = queue.purge()
        assert count == 5
        assert queue.approximate_number_of_messages() == 0

    def test_get_dlq_messages_returns_list(self, queue, dlq):
        queue.send_message({"x": 1})
        for _ in range(3):
            msgs = queue.receive_messages()
            queue.nack_message(msgs[0].message_id, "err")
        dlq_msgs = queue.get_dlq_messages()
        assert len(dlq_msgs) == 1
        assert isinstance(dlq_msgs[0], DLQMessage)
        assert dlq_msgs[0].failure_reason == "err"

    def test_delete_nonexistent_returns_false(self, queue):
        result = queue.delete_message("nonexistent-receipt")
        assert result is False


# ---------------------------------------------------------------------------
# DynamoDBTable
# ---------------------------------------------------------------------------

class TestDynamoDBTable:
    def test_put_and_get_item(self, table):
        item = DynamoItem(pk="PARTICIPANT#P001", sk="PROFILE", attributes={"name": "Alice", "age": 30})
        table.put_item(item)
        retrieved = table.get_item("PARTICIPANT#P001", "PROFILE")
        assert retrieved is not None
        assert retrieved.attributes["name"] == "Alice"

    def test_get_nonexistent_returns_none(self, table):
        result = table.get_item("PARTICIPANT#P999", "PROFILE")
        assert result is None

    def test_put_item_overwrites_existing(self, table):
        item = DynamoItem(pk="P001", sk="PROFILE", attributes={"status": "active"})
        table.put_item(item)
        item2 = DynamoItem(pk="P001", sk="PROFILE", attributes={"status": "discharged"})
        table.put_item(item2)
        retrieved = table.get_item("P001", "PROFILE")
        assert retrieved.attributes["status"] == "discharged"

    def test_condition_not_exists_blocks_overwrite(self, table):
        item = DynamoItem(pk="P001", sk="PROFILE", attributes={"x": 1})
        table.put_item(item)
        item2 = DynamoItem(pk="P001", sk="PROFILE", attributes={"x": 2})
        result = table.put_item(item2, condition_not_exists=True)
        assert result is False
        assert table.get_item("P001", "PROFILE").attributes["x"] == 1

    def test_delete_item_removes_it(self, table):
        item = DynamoItem(pk="P001", sk="PROFILE", attributes={})
        table.put_item(item)
        result = table.delete_item("P001", "PROFILE")
        assert result is True
        assert table.get_item("P001", "PROFILE") is None

    def test_delete_nonexistent_returns_false(self, table):
        result = table.delete_item("P999", "PROFILE")
        assert result is False

    def test_query_by_pk(self, table):
        table.put_item(DynamoItem(pk="P001", sk="EVENT#2026-01-01", attributes={"type": "enrollment"}))
        table.put_item(DynamoItem(pk="P001", sk="EVENT#2026-02-01", attributes={"type": "assessment"}))
        table.put_item(DynamoItem(pk="P002", sk="EVENT#2026-01-01", attributes={"type": "enrollment"}))
        results = table.query("P001")
        assert len(results) == 2
        assert all(r.pk == "P001" for r in results)

    def test_query_with_sk_prefix(self, table):
        table.put_item(DynamoItem(pk="P001", sk="EVENT#2026-01-01", attributes={}))
        table.put_item(DynamoItem(pk="P001", sk="EVENT#2026-02-01", attributes={}))
        table.put_item(DynamoItem(pk="P001", sk="PROFILE", attributes={}))
        results = table.query("P001", sk_prefix="EVENT#")
        assert len(results) == 2

    def test_query_returns_sorted_by_sk(self, table):
        table.put_item(DynamoItem(pk="P001", sk="EVENT#2026-03-01", attributes={}))
        table.put_item(DynamoItem(pk="P001", sk="EVENT#2026-01-01", attributes={}))
        table.put_item(DynamoItem(pk="P001", sk="EVENT#2026-02-01", attributes={}))
        results = table.query("P001")
        sks = [r.sk for r in results]
        assert sks == sorted(sks)

    def test_scan_no_filter(self, table):
        for i in range(5):
            table.put_item(DynamoItem(pk=f"P{i:03d}", sk="PROFILE", attributes={}))
        results = table.scan()
        assert len(results) == 5

    def test_scan_with_filter(self, table):
        table.put_item(DynamoItem(pk="P001", sk="PROFILE", attributes={"status": "active"}))
        table.put_item(DynamoItem(pk="P002", sk="PROFILE", attributes={"status": "discharged"}))
        table.put_item(DynamoItem(pk="P003", sk="PROFILE", attributes={"status": "active"}))
        results = table.scan(filter_attr="status", filter_val="active")
        assert len(results) == 2

    def test_update_item(self, table):
        table.put_item(DynamoItem(pk="P001", sk="PROFILE", attributes={"status": "pending"}))
        updated = table.update_item("P001", "PROFILE", {"status": "active", "enrolled_at": "2026-04-07"})
        assert updated is not None
        assert updated.attributes["status"] == "active"
        assert updated.attributes["enrolled_at"] == "2026-04-07"

    def test_update_nonexistent_returns_none(self, table):
        result = table.update_item("P999", "PROFILE", {"status": "active"})
        assert result is None

    def test_count(self, table):
        for i in range(4):
            table.put_item(DynamoItem(pk=f"P{i}", sk="PROFILE", attributes={}))
        assert table.count() == 4

    def test_item_to_dict(self):
        item = DynamoItem(pk="P001", sk="PROFILE", attributes={"name": "Bob"})
        d = item.to_dict()
        assert d["pk"] == "P001"
        assert d["sk"] == "PROFILE"
        assert d["name"] == "Bob"

    def test_item_with_ttl(self):
        item = DynamoItem(pk="P001", sk="SESSION", attributes={}, ttl=9999999999)
        d = item.to_dict()
        assert d["ttl"] == 9999999999

    def test_item_composite_key(self):
        item = DynamoItem(pk="P001", sk="PROFILE", attributes={})
        assert item.composite_key == ("P001", "PROFILE")


# ---------------------------------------------------------------------------
# DynamoDBTable GSI
# ---------------------------------------------------------------------------

class TestDynamoDBTableGSI:
    def test_gsi_query_returns_items(self, table_with_gsi):
        item = DynamoItem(pk="P001", sk="PROFILE", attributes={"by-study_pk": "STUDY#ALPHA", "by-study_sk": "P001"})
        table_with_gsi.put_item(item)
        results = table_with_gsi.query_gsi("by-study", "STUDY#ALPHA")
        assert len(results) == 1
        assert results[0].pk == "P001"

    def test_gsi_query_unknown_index_returns_empty(self, table_with_gsi):
        results = table_with_gsi.query_gsi("unknown-index", "STUDY#ALPHA")
        assert results == []

    def test_gsi_multiple_items_same_pk(self, table_with_gsi):
        for i in range(3):
            item = DynamoItem(pk=f"P{i:03d}", sk="PROFILE", attributes={"by-study_pk": "STUDY#BETA", "by-study_sk": f"P{i:03d}"})
            table_with_gsi.put_item(item)
        results = table_with_gsi.query_gsi("by-study", "STUDY#BETA")
        assert len(results) == 3

    def test_gsi_updated_on_put(self, table_with_gsi):
        item = DynamoItem(pk="P001", sk="PROFILE", attributes={"by-study_pk": "STUDY#OLD", "by-study_sk": "P001"})
        table_with_gsi.put_item(item)
        # Update to new study
        item2 = DynamoItem(pk="P001", sk="PROFILE", attributes={"by-study_pk": "STUDY#NEW", "by-study_sk": "P001"})
        table_with_gsi.put_item(item2)
        old_results = table_with_gsi.query_gsi("by-study", "STUDY#OLD")
        new_results = table_with_gsi.query_gsi("by-study", "STUDY#NEW")
        assert len(old_results) == 0
        assert len(new_results) == 1


# ---------------------------------------------------------------------------
# LambdaFunction
# ---------------------------------------------------------------------------

class TestLambdaFunction:
    def test_successful_invocation(self):
        def handler(event, ctx):
            return {"processed": True, "count": len(event.get("Records", []))}

        fn = LambdaFunction("process-health-event", handler)
        event = {"Records": [{"body": '{"participant_id": "P001"}'}]}
        result = fn.invoke(event)
        assert result.success
        assert result.status_code == 200
        assert result.body["processed"] is True

    def test_failed_invocation_returns_500(self):
        def handler(event, ctx):
            raise ValueError("Invalid payload schema")

        fn = LambdaFunction("validate-schema", handler)
        result = fn.invoke({})
        assert not result.success
        assert result.status_code == 500
        assert "Invalid payload schema" in result.error

    def test_invocation_count_increments(self):
        fn = LambdaFunction("counter", lambda e, c: {})
        fn.invoke({})
        fn.invoke({})
        assert fn.invocation_count == 2

    def test_error_count_tracks_failures(self):
        fn = LambdaFunction("failing-fn", lambda e, c: 1 / 0)
        fn.invoke({})
        fn.invoke({})
        assert fn.error_count == 2

    def test_duration_ms_populated(self):
        fn = LambdaFunction("timed-fn", lambda e, c: {})
        result = fn.invoke({})
        assert result.duration_ms >= 0

    def test_lambda_result_has_unique_invocation_id(self):
        fn = LambdaFunction("fn", lambda e, c: {})
        r1 = fn.invoke({})
        r2 = fn.invoke({})
        assert r1.invocation_id != r2.invocation_id

    def test_invoke_from_sqs_processes_messages(self):
        processed = []

        def handler(event, ctx):
            import json
            for record in event["Records"]:
                body = json.loads(record["body"])
                processed.append(body["participant_id"])
            return {"processed": len(event["Records"])}

        fn = LambdaFunction("sqs-processor", handler)
        q = SQSQueue("test-queue")
        q.send_message({"participant_id": "P001"})
        q.send_message({"participant_id": "P002"})

        fn.invoke_from_sqs(q, batch_size=10)
        assert "P001" in processed or "P002" in processed
        assert q.approximate_number_of_messages() == 0

    def test_invoke_from_sqs_nacks_on_failure(self):
        def bad_handler(event, ctx):
            raise RuntimeError("DynamoDB throttle")

        fn = LambdaFunction("failing-sqs", bad_handler)
        q = SQSQueue("test-queue", max_receive_count=5)
        q.send_message({"x": 1})
        fn.invoke_from_sqs(q, batch_size=1)
        # Message should remain in queue (not deleted)
        assert q.approximate_number_of_messages() == 1


# ---------------------------------------------------------------------------
# StepFunctionsStateMachine
# ---------------------------------------------------------------------------

class TestStepFunctionsStateMachine:
    def _build_simple_machine(self, steps=None) -> StepFunctionsStateMachine:
        sm = StepFunctionsStateMachine("health-onboarding")

        def validate(state):
            if not state.get("participant_id"):
                raise ValueError("Missing participant_id")
            return {"validated": True}

        def enrich(state):
            return {"study_arm": "CONTROL", "enrolled": True}

        sm.add_step(StepDefinition("Validate", StepState.TASK, handler=validate, next_step="Enrich"))
        sm.add_step(StepDefinition("Enrich", StepState.TASK, handler=enrich, next_step="Success"))
        sm.add_step(StepDefinition("Success", StepState.SUCCEED, is_end=True))
        sm.set_start("Validate")
        return sm

    def test_successful_execution(self):
        sm = self._build_simple_machine()
        record = sm.start_execution({"participant_id": "P001"})
        assert record.status == ExecutionStatus.SUCCEEDED
        assert record.output["validated"] is True
        assert record.output["enrolled"] is True

    def test_execution_id_unique(self):
        sm = self._build_simple_machine()
        r1 = sm.start_execution({"participant_id": "P001"})
        r2 = sm.start_execution({"participant_id": "P002"})
        assert r1.execution_id != r2.execution_id

    def test_execution_steps_recorded(self):
        sm = self._build_simple_machine()
        record = sm.start_execution({"participant_id": "P001"})
        assert "Validate" in record.steps_executed
        assert "Enrich" in record.steps_executed

    def test_failed_execution_on_missing_input(self):
        sm = self._build_simple_machine()
        record = sm.start_execution({})  # missing participant_id
        assert record.status == ExecutionStatus.FAILED
        assert "participant_id" in record.error

    def test_catch_handler_on_error(self):
        sm = StepFunctionsStateMachine("error-handler-test")

        def risky(state):
            raise RuntimeError("downstream failure")

        sm.add_step(StepDefinition("RiskyStep", StepState.TASK, handler=risky, next_step="Success", catch="HandleError"))
        sm.add_step(StepDefinition("HandleError", StepState.TASK,
                                   handler=lambda s: {"handled": True}, next_step="Success"))
        sm.add_step(StepDefinition("Success", StepState.SUCCEED, is_end=True))
        sm.set_start("RiskyStep")

        record = sm.start_execution({"x": 1})
        assert record.status == ExecutionStatus.SUCCEEDED
        assert record.output.get("handled") is True

    def test_fail_state_terminates_execution(self):
        sm = StepFunctionsStateMachine("fail-test")
        sm.add_step(StepDefinition("FailStep", StepState.FAIL, is_end=True))
        sm.set_start("FailStep")
        record = sm.start_execution({})
        assert record.status == ExecutionStatus.FAILED

    def test_list_executions_all(self):
        sm = self._build_simple_machine()
        sm.start_execution({"participant_id": "P001"})
        sm.start_execution({"participant_id": "P002"})
        executions = sm.list_executions()
        assert len(executions) == 2

    def test_list_executions_filtered_by_status(self):
        sm = self._build_simple_machine()
        sm.start_execution({"participant_id": "P001"})
        sm.start_execution({})  # will fail
        succeeded = sm.list_executions(status=ExecutionStatus.SUCCEEDED)
        failed = sm.list_executions(status=ExecutionStatus.FAILED)
        assert len(succeeded) == 1
        assert len(failed) == 1

    def test_describe_execution(self):
        sm = self._build_simple_machine()
        record = sm.start_execution({"participant_id": "P001"})
        described = sm.describe_execution(record.execution_id)
        assert described is not None
        assert described.execution_id == record.execution_id

    def test_describe_unknown_execution_returns_none(self):
        sm = self._build_simple_machine()
        result = sm.describe_execution("nonexistent-id")
        assert result is None

    def test_get_execution_history(self):
        sm = self._build_simple_machine()
        record = sm.start_execution({"participant_id": "P001"})
        history = sm.get_execution_history(record.execution_id)
        assert len(history) >= 2

    def test_undefined_start_step_raises(self):
        sm = StepFunctionsStateMachine("bad-machine")
        sm.add_step(StepDefinition("A", StepState.TASK, is_end=True))
        with pytest.raises(ValueError):
            sm.set_start("NonexistentStep")

    def test_no_start_step_raises_runtime(self):
        sm = StepFunctionsStateMachine("no-start")
        sm.add_step(StepDefinition("A", StepState.SUCCEED, is_end=True))
        with pytest.raises(RuntimeError):
            sm.start_execution({})

    def test_undefined_next_step_fails_execution(self):
        sm = StepFunctionsStateMachine("broken-flow")
        sm.add_step(StepDefinition("Start", StepState.TASK,
                                   handler=lambda s: {}, next_step="Ghost"))
        sm.set_start("Start")
        record = sm.start_execution({})
        assert record.status == ExecutionStatus.FAILED
