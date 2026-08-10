# AI Agent × OpenTelemetry × Databricks (DABs)

Declarative Automation Bundles で倉庫オペレーション用エージェントを動かし、**OpenTelemetry GenAI spans を Unity Catalog（Delta）に貯めて SQL 分析**するデモです。

Zenn「OpenTelemetryの知見を、記事にしよう」OpenTelemetry部門向け。

## アーキテクチャ

### 既定: Zerobus Ingest OTLP → Unity Catalog（カスタム S3）

```text
databricks bundle run
        │
        ▼
Lakeflow Job (serverless notebook)
  warehouse agent
    ├─ invoke_agent / chat / execute_tool  (OTel GenAI semconv)
    └─ OTLP/gRPC ──► Zerobus Ingest
                         │
                         ▼
              otel_zerobus.otel_demo.agent_otel_spans
              (managed on s3://nextgen-databricks/...)
```

### 代替: Spark/Delta sink（`export_mode=delta`）

Zerobus が使えない環境向け。メモリ上のスパンを Spark で `*_genai_spans` に書く。

## 前提インフラ（Zerobus 用）

| リソース | 名前 |
|---|---|
| S3 | `s3://nextgen-databricks`（us-west-2） |
| IAM Role | `databricks-uc-nextgen-databricks` |
| Storage Credential | `nextgen_databricks_s3` |
| External Location | `nextgen_databricks_location` |
| Catalog | `otel_zerobus`（MANAGED LOCATION on S3） |
| Secret Scope | `otel-demo`（SP `client_id` / `client_secret`） |

## 前提

- Databricks CLI v0.218+
- Unity Catalog が使えるワークスペース
- profile 例: `taka`

## クイックスタート

```powershell
databricks auth login --profile taka
databricks bundle validate -t dev --profile taka
databricks bundle deploy -t dev --profile taka

# エージェント実行（OTel → Delta）
databricks bundle run -t dev --profile taka run_warehouse_agent

# SQL 分析
databricks bundle run -t dev --profile taka analyze_otel_traces --params trace_id=<trace_id>
```

既定の書き込み先: `test_catalog.otel_demo_dev.agent_genai_spans`

## Bundle 内ジョブ

| キー | 役割 |
|---|---|
| `run_warehouse_agent` | エージェント実行 & OTel spans → UC Delta |
| `analyze_otel_traces` | トークン / ツール / 遅延の SQL 分析 |
| `compare_llm_providers` | mock vs Databricks Model Serving のトークン・遅延比較 |
| `alert_error_spans` | 直近 ERROR span を検知してアラート行を書き、必要なら Job を失敗させる |
| `setup_otel_tables` | （任意）旧 Zerobus 用フル OTLP スキーマ |

## LLM 比較ジョブ（mock vs Model Serving）

同じクエリを in-process で 2 回実行し、`{prefix}_llm_comparisons` に並記します（既定 `export_mode=delta`）。

```powershell
databricks bundle deploy -t dev --profile taka
databricks bundle run -t dev --profile taka compare_llm_providers
```

- Model Serving エンドポイントへのアクセスが必要です（既定モデル: `databricks-meta-llama-3-3-70b-instruct` / 変数 `databricks_model`）
- 認証トークンは secrets `databricks_token`、無い場合はノートブック runtime の `apiToken` を使います（値はログに出しません）
- Databricks 側が失敗しても mock 行は残し、比較表に `status=ERROR` を記録します
- 比較間は `shutdown_telemetry()` → `setup_telemetry()` で TracerProvider をリセットします

分析 SQL: `sql/04_llm_comparison.sql`

## ERROR span アラートジョブ

直近の ERROR span を UC からスキャンし、`{prefix}_span_alerts` に評価行を書きます。`fail_on_alert=true` のとき Job を意図的に失敗させ、Databricks Job 通知をアラートチャネルにします。

```powershell
# ERROR span を seed して検知 → Job 失敗（通知デモ）
databricks bundle run -t dev --profile taka alert_error_spans --params seed_failure=true

# 既存 ERROR のみスキャン（seed なし）
databricks bundle run -t dev --profile taka alert_error_spans
```

分析 SQL: `sql/05_error_span_alerts.sql`

## export_mode

| 値 | 用途 |
|---|---|
| `delta`（既定） | メモリ収集 → Spark で UC に append |
| `console` | ローカル確認 |
| `collector` | 外部 OTLP Collector |
| `zerobus` | 任意。非 default storage の UC が必要 |

## ローカル

```powershell
pip install -e ".[dev]"
python -m warehouse_agent.main --provider mock --export console
pytest
```

## 記事で書けるポイント

1. AI エージェントを **OTel GenAI semconv** で計装する
2. Databricks 上で動かし、**Lakehouse に一次テレメトリを残す**
3. Zerobus の default storage 制約と、**Spark sink という現実的な回避**
4. SQL でトークン・ツール失敗・遅延を見る

## 参考

- [OpenTelemetry GenAI semantic conventions](https://opentelemetry.io/docs/specs/semconv/gen-ai/)
- [Declarative Automation Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)
- [Zerobus limits（default storage 非対応）](https://docs.databricks.com/aws/en/ingestion/zerobus-limits)
