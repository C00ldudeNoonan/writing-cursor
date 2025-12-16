---
title: "Building AI-Powered Data Pipelines with Dagster and DSPy"
slug: building-ai-powered-data-pipelines-dagster-dspy
date: 2025-01-27
author: [Name]
tags: [dagster, dspy, ai, llm, data-pipelines, orchestration, mlops]
category: Engineering
status: draft
target_audience: intermediate
estimated_read_time: 20min
---

# Building AI-Powered Data Pipelines with Dagster and DSPy

## The AI Pipeline Problem

You've built a data pipeline that ingests economic indicators, transforms them through dbt, and now you want to add AI analysis. You write a Python script that calls an LLM API, passes in some data, and gets back insights. It works locally. You deploy it. Then reality hits: the analysis runs twice and gives different results. You can't reproduce the "good" run. You have no idea how much it costs. You can't tell if the model got better or worse over time. And when it breaks at 2 AM, you're debugging in the dark.

**The problem:** AI workflows need the same engineering rigor as data workflows—dependency management, observability, versioning, and reproducibility. But most AI code lives in notebooks or standalone scripts, disconnected from your data infrastructure.

**This post shows you how to treat AI analysis as first-class data assets**—so you can version models, track costs, ensure reproducibility, and maintain the same engineering standards you expect from your data pipelines.

---

## Why This Matters: The AI Engineering Gap

### The Reproducibility Problem

LLMs are non-deterministic. The same prompt with the same data can produce different outputs. In a data pipeline context, this creates a nightmare scenario: you can't reproduce yesterday's analysis, you can't debug why recommendations changed, and you can't confidently compare model versions.

Traditional data engineering has solved this: version your code, version your data, track lineage. But AI workflows often skip these practices. The result? You're flying blind when something goes wrong.

### The Observability Gap

When a SQL query runs slowly, you profile it. When a dbt model fails, you check the logs. But when an LLM analysis produces unexpected results, what do you check? Most teams don't track:

- Which model version was used
- What input data was passed
- How many tokens were consumed (and what it cost)
- Whether optimized prompts performed better than baselines
- Historical performance trends

Without this metadata, you're debugging in the dark. You can't answer basic questions like "Why did the analysis change?" or "How much are we spending on LLM calls?"

### The Integration Challenge

AI workflows need to integrate with your existing data infrastructure. They depend on transformed data. They produce outputs that feed downstream systems. They need to run on schedules. They need to handle failures gracefully.

But most AI code lives in isolation—Jupyter notebooks, standalone scripts, or separate services. This creates integration debt: manual coordination, brittle dependencies, and disconnected observability.

---

## The Framework: Treating AI as Data Assets

The key insight is simple: **treat AI analysis the same way you treat data transformations**. Each analysis becomes a materializable, versioned, observable asset in your pipeline.

This requires two frameworks working together:

**Dagster** provides the orchestration layer:
- Asset dependencies ensure AI analysis runs after data is ready
- Observability tracks runs, costs, and performance
- Resources manage LLM configuration and connections
- Scheduling automates analysis workflows

**DSPy** provides the AI framework:
- Structured signatures define inputs and outputs
- Modules compose reusable analysis components
- Optimization improves prompts automatically
- Versioning tracks model evolution

The combination creates a bridge between data engineering and AI development. You get the engineering rigor of data pipelines with the flexibility of modern LLM frameworks.

---

## Integration Patterns

### Pattern 1: DSPy Resources as Dagster Resources

Wrap DSPy modules in Dagster's resource system to centralize LLM configuration and lifecycle management. This pattern provides dependency injection, environment-specific configuration, and automatic initialization.

The resource handles provider selection (OpenAI, Gemini, or Anthropic), API key resolution, and DSPy configuration:

```python
# From: https://github.com/C00ldudeNoonan/economic-data-project/blob/main/macro_agents/src/macro_agents/defs/agents/economy_state_analyzer.py

def setup_for_execution(self, context) -> None:
    """Initialize DSPy when the resource is used."""
    # Get provider from env var if not set directly
    provider = object.__getattribute__(self, "provider")
    if isinstance(provider, dg.EnvVar):
        provider = provider.value or "openai"
    elif not provider:
        provider = os.getenv("LLM_PROVIDER", "openai")

    # Get API keys from env vars if not set directly
    openai_key = self.openai_api_key
    if isinstance(openai_key, dg.EnvVar):
        openai_key = openai_key.value
    elif not openai_key:
        openai_key = os.getenv("OPENAI_API_KEY")

    # ... similar logic for Gemini and Anthropic ...

    # Determine API key based on provider
    if provider == "openai":
        api_key = openai_key
        model_str = f"openai/{model_name_val}"
    elif provider == "gemini":
        api_key = gemini_key
        model_str = f"gemini/{model_name_val}"
    elif provider == "anthropic":
        api_key = anthropic_key
        model_str = f"anthropic/{model_name_val}"

    # Store provider for metadata
    self._provider = provider

    # Configure DSPy with the selected provider
    lm = dspy.LM(model=model_str, api_key=api_key)
    dspy.settings.configure(lm=lm)
    self._lm = lm  # Store LM reference for token tracking
    self._economy_state_analyzer = EconomyStateModule()
    self._optimized_modules_cache = {}
```

The `setup_for_execution` method is called automatically by Dagster when the resource is first used. This pattern ensures that LLM configuration is centralized and can be swapped between environments (dev, staging, prod) without code changes.

**Benefits:**
- **Environment isolation**: Different API keys and models per environment
- **Provider flexibility**: Switch between OpenAI, Gemini, and Anthropic without code changes
- **Lifecycle management**: Resources initialize only when needed
- **Testing**: Mock resources for unit tests

### Pattern 2: DSPy Modules as Dagster Assets

Treat each AI analysis as a Dagster asset. This makes analysis materializable, versioned, and observable—just like your data transformations.

Here's how an economic state analysis becomes an asset:

```python
# From: https://github.com/C00ldudeNoonan/economic-data-project/blob/main/macro_agents/src/macro_agents/defs/agents/economy_state_analyzer.py

@dg.asset(
    kinds={"dspy", "duckdb"},
    group_name="economic_analysis",
    description="Analyze current economic indicators and commodity data to determine the state of the economy",
    deps=[
        dg.AssetKey(["fred_series_latest_aggregates"]),
        dg.AssetKey(["leading_econ_return_indicator"]),
        dg.AssetKey(["us_sector_summary"]),
        dg.AssetKey(["energy_commodities_summary"]),
        dg.AssetKey(["input_commodities_summary"]),
        dg.AssetKey(["agriculture_commodities_summary"]),
    ],
)
def analyze_economy_state(
    context: dg.AssetExecutionContext,
    config: EconomicAnalysisConfig,
    md: MotherDuckResource,
    economic_analysis: EconomicAnalysisResource,
    gcs: Optional["GCSResource"] = None,
) -> dg.MaterializeResult:
    """
    Asset that analyzes the current state of the economy based on economic indicators.
    """
    context.log.info(
        f"Starting economy state analysis (personality: {config.personality})..."
    )

    # Gather upstream data
    economic_data = economic_analysis.get_economic_data(md)
    commodity_data = economic_analysis.get_commodity_data(md)

    # Try to load optimized module, fallback to baseline
    optimized_analyzer = None
    if economic_analysis.use_optimized_models and gcs:
        optimized_analyzer = economic_analysis.load_optimized_module(
            module_name="economy_state",
            md_resource=md,
            gcs_resource=gcs,
            context=context,
        )

    analyzer_to_use = (
        optimized_analyzer
        if optimized_analyzer
        else economic_analysis.economy_state_analyzer
    )

    # Track token usage before analysis
    initial_history_length = (
        len(economic_analysis._lm.history) if hasattr(economic_analysis, "_lm") else 0
    )

    # Run the analysis
    analysis_result = analyzer_to_use(
        economic_data=economic_data,
        commodity_data=commodity_data,
        personality=config.personality,
    )

    # Calculate token usage
    token_usage = _get_token_usage(economic_analysis, initial_history_length, context)

    # Store results with full metadata
    json_result = {
        "analysis_type": "economy_state",
        "analysis_content": analysis_result.analysis,
        "analysis_timestamp": datetime.now().isoformat(),
        "model_name": economic_analysis.model_name,
        "personality": config.personality,
        "dagster_run_id": context.run_id,
        "dagster_asset_key": str(context.asset_key),
    }

    md.write_results_to_table(
        [json_result],
        output_table="economy_state_analysis",
        if_exists="append",
        context=context,
    )

    return dg.MaterializeResult(metadata={
        "token_usage": token_usage,
        "provider": economic_analysis.provider,
        "model_name": economic_analysis.model_name,
        # ... additional metadata
    })
```

This asset demonstrates several key integration points:

- **Explicit dependencies**: The `deps` parameter ensures analysis only runs after upstream dbt models are materialized
- **Resource injection**: Receives both database (`md`) and DSPy (`economic_analysis`) resources
- **Optimized model loading**: Checks for optimized models from GCS before falling back to baseline
- **Token tracking**: Monitors LLM usage for cost management
- **Result storage**: Persists analysis with full metadata including Dagster run IDs for reproducibility

### Pattern 3: Dependency Management

Dagster's asset dependency system ensures AI analysis only runs when upstream data is ready. The dependency graph is automatically visualized in the Dagster UI, making data flow and debugging straightforward.

All assets are registered in a central `Definitions` object:

```python
# From: https://github.com/C00ldudeNoonan/economic-data-project/blob/main/macro_agents/src/macro_agents/definitions.py

defs = dg.Definitions(
    assets=[
        # Data ingestion assets
        fred_raw,
        treasury_yields_raw,
        housing_inventory_raw,
        # ... other raw data assets ...
        
        # Transformation assets (dbt)
        full_dbt_assets,
        
        # AI analysis assets
        analyze_economy_state,
        analyze_asset_class_relationships,
        generate_investment_recommendations,
        
        # Backtesting and optimization
        backtest_analyze_economy_state,
        evaluate_backtest_recommendations,
        optimize_dspy_modules,
        promote_optimized_model_to_production,
    ],
)
```

Dagster automatically builds the dependency graph from `deps` declarations. When you materialize `analyze_economy_state`, Dagster ensures all upstream dbt models run first. The UI shows the full graph, making it easy to understand data flow and debug issues.

### Pattern 4: Configuration and Scheduling

Dagster schedules can pass configuration to assets, enabling parameterized AI analysis runs. This is particularly useful for running the same analysis with different "personalities" or model configurations.

```python
# From: https://github.com/C00ldudeNoonan/economic-data-project/blob/main/macro_agents/src/macro_agents/defs/schedules.py

monthly_economic_analysis_schedule_skeptical = ScheduleDefinition(
    name="monthly_economic_analysis_schedule_skeptical",
    cron_schedule="0 9 1-7 * 0",  # First Sunday of each month at 9 AM EST
    execution_timezone="America/New_York",
    job_name="monthly_economic_analysis_job_skeptical",
    description="Monthly economic analysis pipeline (skeptical/bearish)",
    run_config={
        "ops": {
            "analyze_economy_state": {
                "config": {
                    "personality": "skeptical",
                }
            },
            "generate_investment_recommendations": {
                "config": {
                    "personality": "skeptical",
                }
            },
        }
    },
)
```

This schedule runs monthly with a "skeptical" personality, which biases the analysis toward defensive positioning and risk awareness. Separate schedules run with "neutral" and "bullish" personalities, providing multiple perspectives on the same data.

---

## Practical Examples

### Example 1: Economic State Analysis with DSPy Signatures

DSPy signatures structure LLM interactions with type-safe inputs and outputs. The signature defines clear fields with detailed descriptions that guide the LLM's behavior.

```python
# From: https://github.com/C00ldudeNoonan/economic-data-project/blob/main/macro_agents/src/macro_agents/defs/agents/economy_state_analyzer.py

class EconomyStateAnalysisSignature(dspy.Signature):
    """Analyze current economic indicators to determine the state of the economy."""

    economic_data: str = dspy.InputField(
        desc="CSV data containing latest economic indicators with current values and percentage changes over 3m, 6m, 1y periods"
    )

    commodity_data: str = dspy.InputField(
        desc="CSV data containing commodity price performance across energy, industrial/input, and agricultural commodities with returns, volatility, and trends over different time periods"
    )

    personality: str = dspy.InputField(
        desc="Analytical personality: 'skeptical' (default, bearish, focuses on risks and downside), 'neutral' (balanced, objective), or 'bullish' (optimistic, focuses on opportunities and upside)"
    )

    analysis: str = dspy.OutputField(
        desc="""Comprehensive economic state analysis reflecting the specified personality perspective, including:
        1. Current Economic Cycle Position (Early/Expansion/Late/Recession with confidence level 0-1)
        2. Key Economic Indicators Analysis
        3. Commodity Market Analysis
        4. Leading Indicators Assessment
        5. Economic Cycle Phase Characteristics
        6. Risk Factors (skeptical: emphasize risks, neutral: balanced, bullish: acknowledge but minimize)
        
        Focus on quantitative metrics, trends, and leading indicators to provide a clear assessment of the current economic state from the specified perspective."""
    )
```

The signature's detailed output description acts as a structured prompt, ensuring consistent analysis format across runs. The personality parameter allows the same module to produce different analytical perspectives without code changes.

**Why this works:**
- **Type safety**: Inputs and outputs are clearly defined
- **Structured prompts**: Detailed descriptions guide LLM behavior
- **Reproducibility**: Same signature produces consistent structure
- **Flexibility**: Personality parameter enables multiple perspectives

### Example 2: Model Optimization Workflow

One of the most powerful aspects of combining DSPy with Dagster is the ability to optimize models using historical backtest data, then promote improved versions to production—all within the same orchestration framework.

```python
# From: https://github.com/C00ldudeNoonan/economic-data-project/blob/main/macro_agents/src/macro_agents/defs/agents/backtest_optimizer.py

@dg.asset(
    kinds={"dspy", "duckdb", "gcs"},
    group_name="optimization",
    description="Optimize DSPy modules using MIPROv2 optimizer with backtest data",
    deps=[prepare_optimization_training_data],
)
def optimize_dspy_modules(
    context: dg.AssetExecutionContext,
    config: OptimizationConfig,
    md: MotherDuckResource,
    gcs: GCSResource,
    economic_analysis: EconomicAnalysisResource,
) -> dg.MaterializeResult:
    """
    Optimize DSPy modules using MIPROv2 optimizer.
    
    This asset:
    1. Loads baseline modules
    2. Prepares training examples from backtest data
    3. Runs MIPROv2 optimizer
    4. Evaluates optimized modules
    5. Saves to GCS if improvement >= threshold
    6. Updates model versions table
    """
    context.log.info("Starting DSPy module optimization...")

    # Ensure model versions table exists
    create_model_versions_table(md, context)

    # Prepare training data from backtest evaluations
    eval_query = f"""
    SELECT 
        backtest_date,
        evaluation_details,
        accuracy_1m,
        accuracy_3m,
        accuracy_6m
    FROM backtest_evaluation_results
    WHERE model_provider = '{config.model_provider}'
        AND model_name = '{config.model_name}'
        AND personality = '{config.personality}'
    ORDER BY backtest_date DESC
    """

    eval_df = md.execute_query(eval_query, read_only=True)
    context.log.info(f"Found {len(eval_df)} evaluation records for training")

    if len(eval_df) < config.min_examples:
        raise ValueError(
            f"Insufficient training data: {len(eval_df)} examples found, "
            f"minimum {config.min_examples} required"
        )

    # ... optimization logic using DSPy's MIPROv2 ...
    # ... evaluation and comparison ...
    # ... save to GCS if improvement meets threshold ...
```

This asset demonstrates a complete MLOps workflow:

1. **Data preparation**: Queries historical backtest evaluations to create training examples
2. **Optimization**: Uses DSPy's MIPROv2 optimizer to improve prompts automatically
3. **Evaluation**: Compares optimized models against baselines
4. **Versioning**: Saves improved models to GCS with metadata tracking
5. **Promotion**: A separate asset promotes models to production when they meet improvement thresholds

The entire process is tracked in Dagster, providing full observability into model evolution over time. You can see which optimizations worked, which didn't, and how model performance changed.

### Example 3: Backtesting and Evaluation

The project includes a comprehensive backtesting system that runs historical analysis and evaluates recommendation accuracy. Backtest assets use snapshot tables to ensure point-in-time correctness, and evaluation assets calculate metrics like recommendation accuracy at 1-month, 3-month, and 6-month horizons.

This creates a feedback loop where optimization assets can learn from past performance. The system can answer questions like "How accurate were our recommendations 3 months ago?" and use that data to improve future models.

---

## Practical Implementation: How to Start

### Step 1: Set Up DSPy Resources

Create a Dagster resource that wraps your DSPy modules. Start with a simple resource that handles one provider, then expand to support multiple providers.

**Key decisions:**
- **Provider selection**: Start with one provider (OpenAI is easiest), add others as needed
- **Configuration**: Use environment variables for API keys, allow override via resource config
- **Token tracking**: Store LM reference for cost tracking

**Common pitfalls:**
- **Hardcoding API keys**: Use `EnvVar` or environment variables, never hardcode
- **Missing error handling**: Provider selection and API key resolution need clear error messages
- **No token tracking**: You'll need this for cost management later

### Step 2: Create Your First AI Asset

Convert an existing AI analysis into a Dagster asset. Start with a simple analysis that has clear inputs and outputs.

**Structure:**
1. Define dependencies on upstream data assets
2. Inject DSPy resource and database resource
3. Load data from upstream assets
4. Run DSPy module
5. Track token usage
6. Store results with metadata

**Key metadata to store:**
- Model name and provider
- Input data versions (via Dagster run IDs)
- Token usage and cost
- Analysis timestamp
- Configuration (personality, model version, etc.)

### Step 3: Add Observability

Track everything you'll need for debugging and optimization:

- **Token usage**: Calculate before and after each LLM call
- **Model versions**: Track which optimized model was used (or baseline)
- **Run metadata**: Store Dagster run IDs for lineage
- **Performance metrics**: Track analysis quality over time

**Token tracking pattern:**
```python
# Track history length before call
initial_history_length = len(economic_analysis._lm.history)

# Run analysis
result = analyzer_to_use(...)

# Calculate tokens used
token_usage = _get_token_usage(economic_analysis, initial_history_length, context)
```

### Step 4: Add Model Versioning

Once you have baseline models working, add optimization and versioning:

1. **Create backtest assets**: Run historical analysis to generate training data
2. **Create evaluation assets**: Calculate accuracy metrics on backtest results
3. **Create optimization assets**: Use DSPy optimizers to improve prompts
4. **Create promotion assets**: Promote optimized models to production when they meet thresholds

**Decision framework:**
- **When to optimize**: After you have at least 20-30 backtest examples
- **Optimization frequency**: Monthly or quarterly, not every run
- **Promotion threshold**: Require at least 5% improvement in key metrics

### Common Pitfalls to Avoid

- **Skipping dependency declarations**: Always declare `deps` explicitly. Dagster can't infer dependencies for AI assets.
- **Not tracking token usage**: You'll need this for cost management and optimization decisions.
- **Relying on "latest" models**: Track versions explicitly. "Latest" breaks reproducibility.
- **Ignoring non-determinism**: Store full analysis content, not just summaries. You'll need it for debugging.
- **Optimizing too early**: Wait until you have enough backtest data (20-30 examples minimum).

---

## Benefits and Lessons Learned

### What You Get

**Reproducibility**: Every analysis run is recorded with full metadata—model version, input data versions, configuration, and results. You can reproduce any analysis or debug issues by examining the stored metadata.

**Observability**: Dagster's UI provides a complete view of the pipeline. You can see which assets ran, how long they took, token usage, and any errors. This is crucial for understanding AI pipeline behavior.

**Versioning**: Model versions are tracked in the database, and optimized models are stored in GCS. The system automatically loads the best available model for each analysis, with fallback to baseline.

**Testing**: DSPy modules can be tested independently, and Dagster assets can be tested with mock resources. This enables proper CI/CD for AI pipelines.

**Cost Management**: Token usage is tracked for every LLM call, enabling cost attribution and optimization. You can see which analyses cost the most and optimize accordingly.

### Challenges We Faced

**Token Tracking**: Extracting accurate token counts from different LLM providers requires provider-specific logic. We implemented a unified tracking system that works across OpenAI, Gemini, and Anthropic, but each provider has quirks.

**Model Versioning**: Managing optimized model artifacts requires careful coordination between DuckDB (metadata), GCS (artifacts), and Dagster (orchestration). We created a model versions table that serves as the source of truth.

**Cost Management**: LLM calls can be expensive, especially during optimization. We implemented caching, model selection logic, and cost tracking to keep expenses under control. Optimization runs can cost $50-200 depending on the dataset size.

**Non-Determinism**: LLM outputs are non-deterministic, which can make debugging challenging. We address this by storing full analysis content, using structured outputs where possible, and running multiple personality perspectives for comparison.

### Best Practices

1. **Use structured signatures**: Detailed DSPy signatures with clear input/output descriptions produce more consistent results than ad-hoc prompts.

2. **Track everything**: Store full analysis content, metadata, and token usage. You'll need it for debugging, optimization, and auditing.

3. **Version models explicitly**: Don't rely on "latest" models. Track versions explicitly and promote them through a controlled process.

4. **Test with backtests**: Historical backtesting provides a realistic test environment that catches issues before production.

5. **Monitor costs**: Track token usage at the asset level and set up alerts for unexpected spikes. Optimization runs can be expensive.

6. **Start simple**: Begin with baseline models, add optimization later. Don't try to build the full MLOps workflow on day one.

---

## Closing: AI Pipelines as First-Class Citizens

Combining Dagster and DSPy creates a powerful framework for building production AI pipelines. Dagster provides the orchestration, observability, and dependency management that AI workflows need, while DSPy provides the structured, optimizable LLM interactions that make AI agents reliable and maintainable.

The key insight is treating AI analysis as first-class data assets. This enables versioning, testing, and optimization workflows that are familiar to data engineers but often missing from AI projects. The result is AI pipelines that are as reliable and maintainable as traditional data pipelines.

As LLMs become more central to data applications, frameworks that bridge data engineering and AI development will become increasingly important. Dagster and DSPy together provide a solid foundation for this new class of applications.

**Three things to do this week:**

1. **Convert one AI analysis to a Dagster asset**: Pick a simple analysis, wrap it in a DSPy signature, and create a Dagster asset. You'll immediately see the benefits of dependency management and observability.

2. **Add token tracking**: Even if you're not optimizing yet, start tracking token usage. You'll be surprised how much you spend, and you'll need this data for optimization decisions later.

3. **Set up a backtest**: Create a simple backtest that runs historical analysis. You don't need optimization yet—just the ability to run analysis on past data and store results.

The patterns demonstrated in the [economic data project](https://github.com/C00ldudeNoonan/economic-data-project) can be adapted to other domains where structured AI analysis is needed—from financial analysis to content moderation to data quality checks. The framework is the same: treat AI as data, version everything, track costs, and optimize systematically.

---

## Appendix: Resources

### Code Examples

The complete implementation is available in the [economic data project repository](https://github.com/C00ldudeNoonan/economic-data-project):

- **DSPy Resources**: `macro_agents/src/macro_agents/defs/agents/economy_state_analyzer.py`
- **AI Assets**: `macro_agents/src/macro_agents/defs/agents/economy_state_analyzer.py`
- **Optimization Workflow**: `macro_agents/src/macro_agents/defs/agents/backtest_optimizer.py`
- **Schedules**: `macro_agents/src/macro_agents/defs/schedules.py`
- **Definitions**: `macro_agents/src/macro_agents/definitions.py`

### Additional Reading

- [Dagster Documentation](https://docs.dagster.io/): Asset-based orchestration and observability
- [DSPy Documentation](https://dspy-docs.vercel.app/): Programmatic LLM framework
- [DSPy Optimization Guide](https://dspy-docs.vercel.app/docs/building-with-dspy/optimization): MIPROv2 and other optimizers

### Tools Mentioned

- **Dagster**: Data orchestration platform with asset-based workflows
- **DSPy**: Framework for building and optimizing AI agents with LLMs
- **DuckDB/MotherDuck**: Embedded analytical database for data storage
- **dbt**: SQL-based transformation framework for data modeling

