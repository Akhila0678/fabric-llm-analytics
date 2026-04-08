"""
LLM API Log Data Generator
Generates realistic synthetic data for LLM API interactions
for use in Microsoft Fabric lakehouse project
"""

import json
import random
from datetime import datetime, timedelta
import pandas as pd


def generate_llm_logs(num_records=5000):
    """
    Generate sample LLM API interaction logs

    Args:
        num_records (int): Number of log records to generate

    Returns:
        list: List of log dictionaries
    """

    models = ["gpt-4", "gpt-3.5-turbo", "claude-sonnet-3.5", "claude-opus"]
    use_cases = ["code_generation", "document_qa", "summarization", "translation", "chat"]
    departments = ["engineering", "product", "sales", "support", "data_science"]

    logs = []
    base_time = datetime.now() - timedelta(days=30)

    for i in range(num_records):
        # Generate timestamp with realistic distribution (more during work hours)
        day_offset = random.randint(0, 29)
        hour = random.choices(
            range(24),
            weights=[1,1,1,2,3,5,8,10,12,15,12,10,8,8,10,12,10,8,5,3,2,1,1,1]
        )[0]

        timestamp = base_time + timedelta(
            days=day_offset,
            hours=hour,
            minutes=random.randint(0, 59),
            seconds=random.randint(0, 59)
        )

        model = random.choice(models)
        use_case = random.choice(use_cases)
        department = random.choice(departments)

        # Realistic token counts based on model and use case
        if "gpt-4" in model:
            input_tokens = random.randint(100, 3000)
            output_tokens = random.randint(50, 1500)
        else:
            input_tokens = random.randint(50, 2000)
            output_tokens = random.randint(30, 1000)

        # Adjust tokens based on use case
        if use_case == "code_generation":
            output_tokens = int(output_tokens * 1.5)
        elif use_case == "summarization":
            output_tokens = int(output_tokens * 0.5)

        # Calculate cost (simplified pricing)
        if "gpt-4" in model:
            cost_per_1k_input = 0.01
            cost_per_1k_output = 0.03
        elif "claude-opus" in model:
            cost_per_1k_input = 0.015
            cost_per_1k_output = 0.075
        elif "claude-sonnet" in model:
            cost_per_1k_input = 0.003
            cost_per_1k_output = 0.015
        else:
            cost_per_1k_input = 0.0015
            cost_per_1k_output = 0.002

        cost = (input_tokens/1000 * cost_per_1k_input) + (output_tokens/1000 * cost_per_1k_output)

        # Latency based on tokens and model
        base_latency = (input_tokens + output_tokens) * random.uniform(0.5, 2.0)
        if "gpt-4" in model:
            base_latency *= 1.3  # GPT-4 is slower

        latency_ms = base_latency

        # Success/failure with realistic error patterns
        success = random.random() > 0.05  # 95% success rate
        error_type = None

        if not success:
            error_type = random.choice([
                "timeout",
                "rate_limit",
                "invalid_request",
                "context_length_exceeded",
                "server_error"
            ])
            # Failed requests cost less
            cost *= 0.1

        log = {
            "request_id": f"req_{i:06d}",
            "timestamp": timestamp.isoformat(),
            "model": model,
            "use_case": use_case,
            "department": department,
            "user_id": f"user_{random.randint(1, 50):03d}",
            "input_tokens": input_tokens,
            "output_tokens": output_tokens if success else 0,
            "total_tokens": input_tokens + output_tokens if success else input_tokens,
            "latency_ms": round(latency_ms, 2),
            "cost_usd": round(cost, 4),
            "success": success,
            "error_type": error_type
        }

        logs.append(log)

    return logs


def main():
    """Main execution function"""

    print("Generating LLM API log data...")
    logs = generate_llm_logs(5000)

    # Save as JSON Lines (one JSON object per line)
    with open('llm_logs.json', 'w') as f:
        for log in logs:
            f.write(json.dumps(log) + '\n')

    # Save as CSV for Fabric upload
    df = pd.DataFrame(logs)
    df.to_csv('llm_logs.csv', index=False)

    # Generate summary statistics
    print(f"\n{'='*60}")
    print(f"✅ Generated {len(logs)} log records")
    print(f"{'='*60}")

    print(f"\nSample record:")
    print(json.dumps(logs[0], indent=2))

    print(f"\n\nDataset Statistics:")
    print(f"{'='*60}")
    print(f"Total Records: {len(logs):,}")
    print(f"Date Range: {df['timestamp'].min()} to {df['timestamp'].max()}")
    print(f"Success Rate: {df['success'].mean()*100:.2f}%")
    print(f"Total Cost: ${df['cost_usd'].sum():.2f}")
    print(f"Avg Latency: {df['latency_ms'].mean():.2f}ms")

    print(f"\n\nRecords by Model:")
    print(df['model'].value_counts())

    print(f"\n\nRecords by Use Case:")
    print(df['use_case'].value_counts())

    print(f"\n\nRecords by Department:")
    print(df['department'].value_counts())

    print(f"\n{'='*60}")
    print(f"Files created:")
    print(f"  - llm_logs.csv (for Fabric upload)")
    print(f"  - llm_logs.json (alternative format)")
    print(f"{'='*60}\n")


if __name__ == "__main__":
    main()
