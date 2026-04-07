"""
pipeline.py — AWS Serverless Data Pipeline simulation for HealthTech.

Demonstrates:
- Lambda-style event-driven data processing
- SQS message queue with dead-letter handling
- DynamoDB NoSQL data store with GSI query patterns
- Step Functions state machine orchestration
- Terraform-ready resource naming conventions
- Python production patterns (dataclasses, enums, typing)
"""

from __future__ import annotations

import hashlib
import json
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Tuple


# ---------------------------------------------------------------------------
# Enumerations
# ---------------------------------------------------------------------------

class MessageStatus(Enum):
    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    PROCESSED = "PROCESSED"
    FAILED = "FAILED"
    DLQ = "DLQ"


class StepState(Enum):
    PASS = "Pass"
    TASK = "Task"
    CHOICE = "Choice"
    WAIT = "Wait"
    SUCCEED = "Succeed"
    FAIL = "Fail"
    PARALLEL = "Parallel"
    MAP = "Map"


class ExecutionStatus(Enum):
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    ABORTED = "ABORTED"


class DynamoKeyType(Enum):
    HASH = "HASH"
    RANGE = "RANGE"


# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------

@dataclass
class SQSMessage:
    """Simulates an SQS message."""
    body: Dict[str, Any]
    message_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    receipt_handle: str = field(default_factory=lambda: hashlib.md5(str(time.time()).encode()).hexdigest())
    receive_count: int = 0
    sent_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    attributes: Dict[str, str] = field(default_factory=dict)

    def to_lambda_event(self) -> Dict[str, Any]:
        return {
            "Records": [{
                "messageId": self.message_id,
                "receiptHandle": self.receipt_handle,
                "body": json.dumps(self.body),
                "attributes": {
                    "ApproximateReceiveCount": str(self.receive_count),
                    "SentTimestamp": str(int(time.time() * 1000)),
                    **self.attributes,
                },
                "eventSource": "aws:sqs",
                "eventSourceARN": "arn:aws:sqs:eu-west-1:123456789012:health-data-queue",
            }]
        }


@dataclass
class DLQMessage:
    """Message moved to Dead Letter Queue after max receive count exceeded."""
    original_message_id: str
    body: Dict[str, Any]
    failure_reason: str
    moved_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    original_receive_count: int = 0


@dataclass
class DynamoItem:
    """Simulates a DynamoDB item."""
    pk: str       # Partition key
    sk: str       # Sort key
    attributes: Dict[str, Any] = field(default_factory=dict)
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    updated_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    ttl: Optional[int] = None  # Unix epoch for TTL expiry

    def to_dict(self) -> Dict[str, Any]:
        d = {"pk": self.pk, "sk": self.sk, **self.attributes, "created_at": self.created_at, "updated_at": self.updated_at}
        if self.ttl is not None:
            d["ttl"] = self.ttl
        return d

    @property
    def composite_key(self) -> Tuple[str, str]:
        return (self.pk, self.sk)


@dataclass
class GSIEntry:
    """A Global Secondary Index entry pointing to a DynamoItem."""
    gsi_pk: str
    gsi_sk: str
    item_pk: str
    item_sk: str


@dataclass
class LambdaResult:
    """Result from a Lambda function invocation."""
    status_code: int
    body: Any
    function_name: str
    invocation_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    duration_ms: float = 0.0
    error: Optional[str] = None

    @property
    def success(self) -> bool:
        return self.status_code == 200 and self.error is None


@dataclass
class StepDefinition:
    """A single step in a Step Functions state machine."""
    name: str
    state_type: StepState
    handler: Optional[Callable] = None
    next_step: Optional[str] = None
    catch: Optional[str] = None  # error handler step name
    is_end: bool = False


@dataclass
class ExecutionRecord:
    """A Step Functions execution record."""
    execution_id: str
    status: ExecutionStatus
    input: Dict[str, Any]
    output: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    started_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    ended_at: Optional[str] = None
    steps_executed: List[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# SQS Queue simulation
# ---------------------------------------------------------------------------

class SQSQueue:
    """Simulates an AWS SQS Standard Queue with DLQ support."""

    def __init__(self, queue_name: str, max_receive_count: int = 3, dlq: Optional["SQSQueue"] = None) -> None:
        self.queue_name = queue_name
        self.max_receive_count = max_receive_count
        self.dlq = dlq
        self._messages: List[SQSMessage] = []
        self._inflight: Dict[str, SQSMessage] = {}
        self._dlq_messages: List[DLQMessage] = []

    def send_message(self, body: Dict[str, Any], delay_seconds: int = 0) -> SQSMessage:
        """Enqueue a new message."""
        msg = SQSMessage(body=body)
        self._messages.append(msg)
        return msg

    def receive_messages(self, max_messages: int = 10, visibility_timeout: int = 30) -> List[SQSMessage]:
        """Pull up to max_messages from the queue."""
        available = [m for m in self._messages if m.message_id not in self._inflight]
        batch = available[:max_messages]
        for msg in batch:
            msg.receive_count += 1
            self._inflight[msg.message_id] = msg
        return batch

    def delete_message(self, receipt_handle: str) -> bool:
        """Delete a successfully processed message."""
        for msg in list(self._messages):
            if msg.receipt_handle == receipt_handle:
                self._messages.remove(msg)
                self._inflight.pop(msg.message_id, None)
                return True
        return False

    def nack_message(self, message_id: str, reason: str = "") -> bool:
        """Return a message to the queue or move to DLQ if max_receive_count exceeded."""
        msg = self._inflight.pop(message_id, None)
        if msg is None:
            return False
        if msg.receive_count >= self.max_receive_count:
            # Move to DLQ
            dlq_msg = DLQMessage(
                original_message_id=msg.message_id,
                body=msg.body,
                failure_reason=reason or "Max receive count exceeded",
                original_receive_count=msg.receive_count,
            )
            self._dlq_messages.append(dlq_msg)
            if self.dlq:
                self.dlq.send_message({"dlq_reason": reason, **msg.body})
            self._messages.remove(msg)
            return True
        # Return to visible pool
        return True

    def approximate_number_of_messages(self) -> int:
        return len(self._messages)

    def dlq_message_count(self) -> int:
        return len(self._dlq_messages)

    def get_dlq_messages(self) -> List[DLQMessage]:
        return list(self._dlq_messages)

    def purge(self) -> int:
        count = len(self._messages)
        self._messages.clear()
        self._inflight.clear()
        return count


# ---------------------------------------------------------------------------
# DynamoDB Table simulation
# ---------------------------------------------------------------------------

class DynamoDBTable:
    """Simulates a DynamoDB table with optional Global Secondary Index."""

    def __init__(self, table_name: str) -> None:
        self.table_name = table_name
        self._items: Dict[Tuple[str, str], DynamoItem] = {}
        self._gsi: Dict[str, List[GSIEntry]] = {}  # gsi_name -> entries

    def add_gsi(self, gsi_name: str) -> None:
        """Register a GSI on this table."""
        self._gsi[gsi_name] = []

    def put_item(self, item: DynamoItem, condition_not_exists: bool = False) -> bool:
        """Put or replace an item. Returns False if condition_not_exists fails."""
        key = item.composite_key
        if condition_not_exists and key in self._items:
            return False
        item.updated_at = datetime.now(timezone.utc).isoformat()
        self._items[key] = item
        # Update GSI projections
        for gsi_name in self._gsi:
            gsi_pk = item.attributes.get(f"{gsi_name}_pk") or item.attributes.get("gsi_pk")
            gsi_sk = item.attributes.get(f"{gsi_name}_sk") or item.attributes.get("gsi_sk")
            if gsi_pk:
                existing = [e for e in self._gsi[gsi_name] if e.item_pk == item.pk and e.item_sk == item.sk]
                for e in existing:
                    self._gsi[gsi_name].remove(e)
                self._gsi[gsi_name].append(GSIEntry(
                    gsi_pk=gsi_pk,
                    gsi_sk=gsi_sk or "",
                    item_pk=item.pk,
                    item_sk=item.sk,
                ))
        return True

    def get_item(self, pk: str, sk: str) -> Optional[DynamoItem]:
        """Retrieve an item by primary key."""
        return self._items.get((pk, sk))

    def delete_item(self, pk: str, sk: str) -> bool:
        """Delete an item. Returns True if it existed."""
        key = (pk, sk)
        if key not in self._items:
            return False
        item = self._items.pop(key)
        # Remove from GSI
        for gsi_name in self._gsi:
            self._gsi[gsi_name] = [e for e in self._gsi[gsi_name] if not (e.item_pk == item.pk and e.item_sk == item.sk)]
        return True

    def query(self, pk: str, sk_prefix: Optional[str] = None) -> List[DynamoItem]:
        """Query items by partition key with optional sort key prefix."""
        results = [item for (p, s), item in self._items.items() if p == pk]
        if sk_prefix:
            results = [item for item in results if item.sk.startswith(sk_prefix)]
        return sorted(results, key=lambda x: x.sk)

    def query_gsi(self, gsi_name: str, gsi_pk: str) -> List[DynamoItem]:
        """Query items via a Global Secondary Index."""
        if gsi_name not in self._gsi:
            return []
        entries = [e for e in self._gsi[gsi_name] if e.gsi_pk == gsi_pk]
        results = []
        for entry in entries:
            item = self._items.get((entry.item_pk, entry.item_sk))
            if item:
                results.append(item)
        return results

    def scan(self, filter_attr: Optional[str] = None, filter_val: Optional[Any] = None) -> List[DynamoItem]:
        """Full table scan with optional attribute filter."""
        items = list(self._items.values())
        if filter_attr is not None:
            items = [item for item in items if item.attributes.get(filter_attr) == filter_val]
        return items

    def update_item(self, pk: str, sk: str, updates: Dict[str, Any]) -> Optional[DynamoItem]:
        """Update attributes on an existing item."""
        item = self._items.get((pk, sk))
        if item is None:
            return None
        item.attributes.update(updates)
        item.updated_at = datetime.now(timezone.utc).isoformat()
        return item

    def count(self) -> int:
        return len(self._items)


# ---------------------------------------------------------------------------
# Lambda Function simulation
# ---------------------------------------------------------------------------

class LambdaFunction:
    """Simulates an AWS Lambda function."""

    def __init__(self, function_name: str, handler: Callable[[Dict, Any], Dict]) -> None:
        self.function_name = function_name
        self.handler = handler
        self.invocation_count = 0
        self.error_count = 0

    def invoke(self, event: Dict[str, Any], context: Any = None) -> LambdaResult:
        """Invoke the Lambda function with the given event."""
        start = time.time()
        self.invocation_count += 1
        try:
            result = self.handler(event, context)
            duration = (time.time() - start) * 1000
            return LambdaResult(
                status_code=200,
                body=result,
                function_name=self.function_name,
                duration_ms=duration,
            )
        except Exception as exc:
            self.error_count += 1
            duration = (time.time() - start) * 1000
            return LambdaResult(
                status_code=500,
                body=None,
                function_name=self.function_name,
                duration_ms=duration,
                error=str(exc),
            )

    def invoke_from_sqs(self, queue: SQSQueue, batch_size: int = 10) -> List[LambdaResult]:
        """Process a batch of messages from an SQS queue."""
        messages = queue.receive_messages(max_messages=batch_size)
        results = []
        for msg in messages:
            result = self.invoke(msg.to_lambda_event())
            if result.success:
                queue.delete_message(msg.receipt_handle)
            else:
                queue.nack_message(msg.message_id, reason=result.error or "Lambda error")
            results.append(result)
        return results


# ---------------------------------------------------------------------------
# Step Functions state machine simulation
# ---------------------------------------------------------------------------

class StepFunctionsStateMachine:
    """Simulates an AWS Step Functions state machine."""

    def __init__(self, name: str) -> None:
        self.name = name
        self._steps: Dict[str, StepDefinition] = {}
        self._start_step: Optional[str] = None
        self._executions: List[ExecutionRecord] = []

    def add_step(self, step: StepDefinition) -> None:
        self._steps[step.name] = step

    def set_start(self, step_name: str) -> None:
        if step_name not in self._steps:
            raise ValueError(f"Step '{step_name}' not defined")
        self._start_step = step_name

    def start_execution(self, input_data: Dict[str, Any]) -> ExecutionRecord:
        """Start an execution of the state machine."""
        if not self._start_step:
            raise RuntimeError("State machine has no start step defined")

        execution_id = str(uuid.uuid4())
        record = ExecutionRecord(
            execution_id=execution_id,
            status=ExecutionStatus.RUNNING,
            input=input_data,
        )
        self._executions.append(record)

        current_step = self._start_step
        state = dict(input_data)

        while current_step:
            step = self._steps.get(current_step)
            if not step:
                record.status = ExecutionStatus.FAILED
                record.error = f"Undefined step: {current_step}"
                record.ended_at = datetime.now(timezone.utc).isoformat()
                return record

            record.steps_executed.append(current_step)

            if step.state_type == StepState.SUCCEED:
                record.status = ExecutionStatus.SUCCEEDED
                record.output = state
                record.ended_at = datetime.now(timezone.utc).isoformat()
                return record

            if step.state_type == StepState.FAIL:
                record.status = ExecutionStatus.FAILED
                record.error = f"Explicit FAIL state: {current_step}"
                record.ended_at = datetime.now(timezone.utc).isoformat()
                return record

            if step.handler:
                try:
                    result = step.handler(state)
                    if isinstance(result, dict):
                        state.update(result)
                except Exception as exc:
                    if step.catch:
                        current_step = step.catch
                        state["error"] = str(exc)
                        continue
                    record.status = ExecutionStatus.FAILED
                    record.error = str(exc)
                    record.ended_at = datetime.now(timezone.utc).isoformat()
                    return record

            if step.is_end:
                record.status = ExecutionStatus.SUCCEEDED
                record.output = state
                record.ended_at = datetime.now(timezone.utc).isoformat()
                return record

            current_step = step.next_step

        record.status = ExecutionStatus.SUCCEEDED
        record.output = state
        record.ended_at = datetime.now(timezone.utc).isoformat()
        return record

    def list_executions(self, status: Optional[ExecutionStatus] = None) -> List[ExecutionRecord]:
        if status:
            return [e for e in self._executions if e.status == status]
        return list(self._executions)

    def describe_execution(self, execution_id: str) -> Optional[ExecutionRecord]:
        for e in self._executions:
            if e.execution_id == execution_id:
                return e
        return None

    def get_execution_history(self, execution_id: str) -> List[str]:
        record = self.describe_execution(execution_id)
        return record.steps_executed if record else []
