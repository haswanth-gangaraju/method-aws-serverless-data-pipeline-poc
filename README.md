# AWS Serverless Data Pipeline POC — HealthTech

A proof-of-concept simulation of an AWS serverless data pipeline for a health tech organisation, demonstrating event-driven processing patterns using Python.

## Architecture

```
Participant Events → [SQS Queue] → [Lambda Functions] → [DynamoDB] → Analytics
                       (buffer)       (processing)       (storage)
                          ↓
                       [Step Functions]
                       (orchestration)
```

## Components

### SQS Queue
- Standard queue with configurable Dead Letter Queue (DLQ) support
- Max receive count enforcement (3 retries → DLQ)
- Batch message receiving
- Simulates Lambda SQS event trigger

### DynamoDB Table
- Single-table design with PK/SK composite keys
- Global Secondary Index (GSI) query support
- TTL attribute support
- Conditional writes (condition_not_exists)
- Update, query by SK prefix, full scan with filter

### Lambda Functions
- Event-driven handler invocation
- SQS batch processing integration
- Error tracking and invocation metrics
- Automatic nack on Lambda failure

### Step Functions State Machine
- Multi-step orchestration (TASK, SUCCEED, FAIL states)
- Error catch and fallback step routing
- Execution history and status tracking
- Input/output state passing between steps

## Tech Stack

- **AWS Lambda** — event-driven serverless processing
- **Amazon SQS** — message queuing with DLQ
- **Amazon DynamoDB** — NoSQL data store with GSI
- **AWS Step Functions** — pipeline orchestration
- **Python** — production pipeline implementation
- **Terraform** — IaC naming conventions throughout

## Running Tests

```bash
pip install -r requirements.txt
pytest tests/ -v
```

## Project Structure

```
method-aws-serverless-data-pipeline-poc/
├── src/
│   └── pipeline.py         # Core AWS serverless simulation
├── tests/
│   └── test_pipeline.py    # Unit tests
├── conftest.py
├── pytest.ini
├── requirements.txt
└── README.md
```
