# Building AI-Powered Data Pipelines with Dagster and DSPy

Integrating AI agents into production data pipelines presents a unique set of challenges. How do you ensure reproducibility when working with non-deterministic LLMs? How do you track costs, version models, and maintain observability across complex AI workflows? These questions led us to explore an interesting combination: **Dagster** for orchestration and **DSPy** for LLM-powered analysis.

This blog post explores an economic data analysis platform that combines traditional data engineering with AI-powered insights. We'll examine how Dagster's asset-based orchestration and DSPy's programmatic LLM framework work together to create production-ready AI pipelines that are reproducible, observable, and maintainable.

## The Architecture

The project follows a layered architecture that transforms raw economic and financial data into actionable investment insights:

**Ingestion Layer** → Raw data from APIs (FRED, Market Stack, BLS) stored in DuckDB/MotherDuck  
**Transformation Layer** → dbt models clean, aggregate, and join data across domains  
**AI Analysis Layer** → DSPy agents analyze transformed data and generate insights  
**Replication Layer** → Results synced to BigQuery for downstream consumption

Dagster serves as the orchestration backbone, managing:
- **Asset dependencies**: Ensuring data flows correctly through ingestion → transformation → analysis
- **Scheduling**: Automated weekly ingestion and monthly analysis runs
- **Observability**: Tracking runs, token usage, and model performance
- **Resource management**: Configuring API keys, database connections, and LLM providers

DSPy provides the AI framework, enabling:
- **Structured prompts**: Type-safe signatures that define inputs and outputs
- **Module composition**: Reusable analysis modules that can be chained together
- **Optimization**: Automatic prompt engineering using techniques like MIPROv2
- **Model versioning**: Tracking and promoting optimized models to production

The key insight is that Dagster treats DSPy modules as first-class assets. Each analysis becomes a materializable, versioned, and observable component in the data pipeline. This creates a natural bridge between data engineering and AI development workflows.

## Integration Patterns

### Pattern 1: DSPy Resources as Dagster Resources

The first pattern involves wrapping DSPy modules in Dagster's resource system. This provides dependency injection, configuration management, and lifecycle control.

```127:199:macro_agents/src/macro_agents/defs/agents/economy_state_analyzer.py
    def setup_for_execution(self, context) -> None:
        """Initialize DSPy when the resource is used."""
        # Get provider from env var if not set directly
        # Access Field value directly using object.__getattribute__ to avoid property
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

        gemini_key = self.gemini_api_key
        if isinstance(gemini_key, dg.EnvVar):
            gemini_key = gemini_key.value
        elif not gemini_key:
            gemini_key = os.getenv("GEMINI_API_KEY")

        anthropic_key = self.anthropic_api_key
        if isinstance(anthropic_key, dg.EnvVar):
            anthropic_key = anthropic_key.value
        elif not anthropic_key:
            anthropic_key = os.getenv("ANTHROPIC_API_KEY")

        # Determine API key based on provider
        api_key = None
        if provider == "openai":
            api_key = openai_key
            if not api_key:
                raise ValueError("openai_api_key is required when provider='openai'")
            # Format model name for OpenAI
            model_name_val = self.model_name
            if isinstance(model_name_val, dg.EnvVar):
                model_name_val = model_name_val.value
            model_str = f"openai/{model_name_val}"
        elif provider == "gemini":
            api_key = gemini_key
            if not api_key:
                raise ValueError("gemini_api_key is required when provider='gemini'")
            # Format model name for Gemini
            model_name_val = self.model_name
            if isinstance(model_name_val, dg.EnvVar):
                model_name_val = model_name_val.value
            model_str = f"gemini/{model_name_val}"
        elif provider == "anthropic":
            api_key = anthropic_key
            if not api_key:
                raise ValueError(
                    "anthropic_api_key is required when provider='anthropic'"
                )
            # Format model name for Anthropic
            model_name_val = self.model_name
            if isinstance(model_name_val, dg.EnvVar):
                model_name_val = model_name_val.value
            model_str = f"anthropic/{model_name_val}"
        else:
            raise ValueError(
                f"Unknown provider: {provider}. Must be 'openai', 'gemini', or 'anthropic'"
            )

        # Store provider for metadata
        self._provider = provider

        lm = dspy.LM(model=model_str, api_key=api_key)
        dspy.settings.configure(lm=lm)
        self._lm = lm  # Store LM reference for token tracking
        self._economy_state_analyzer = EconomyStateModule()
        self._optimized_modules_cache = {}
```

The `setup_for_execution` method is called automatically by Dagster when the resource is first used. It handles provider selection (OpenAI, Gemini, or Anthropic), API key resolution from environment variables, and DSPy configuration. This pattern ensures that LLM configuration is centralized and can be swapped between environments without code changes.

### Pattern 2: DSPy Modules as Dagster Assets

The second pattern treats DSPy analysis as Dagster assets. Each analysis becomes a materializable, versioned component with clear dependencies.

```883:1013:macro_agents/src/macro_agents/defs/agents/economy_state_analyzer.py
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

    This is Step 1 of the economic analysis pipeline. It focuses solely on analyzing
    economic indicators to determine the current economic state and cycle position.

    Returns:
        Dictionary with analysis metadata and results
    """
    context.log.info(
        f"Starting economy state analysis (personality: {config.personality})..."
    )

    context.log.info("Gathering economic data...")
    economic_data = economic_analysis.get_economic_data(md)

    context.log.info("Gathering commodity data...")
    commodity_data = economic_analysis.get_commodity_data(md)

    # Try to load optimized module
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

    # Track token usage
    initial_history_length = (
        len(economic_analysis._lm.history) if hasattr(economic_analysis, "_lm") else 0
    )

    context.log.info(
        f"Running economy state analysis with economic and commodity data (personality: {config.personality})..."
    )
    analysis_result = analyzer_to_use(
        economic_data=economic_data,
        commodity_data=commodity_data,
        personality=config.personality,
    )

    # Calculate token usage
    token_usage = _get_token_usage(economic_analysis, initial_history_length, context)

    analysis_timestamp = datetime.now()
    result = {
        "analysis_timestamp": analysis_timestamp.isoformat(),
        "analysis_date": analysis_timestamp.strftime("%Y-%m-%d"),
        "analysis_time": analysis_timestamp.strftime("%H:%M:%S"),
        "model_name": economic_analysis.model_name,
        "personality": config.personality,
        "analysis_content": analysis_result.analysis,
        "data_sources": {
            "economic_data_table": "fred_series_latest_aggregates",
            "commodity_data_tables": [
                "energy_commodities_summary",
                "input_commodities_summary",
                "agriculture_commodities_summary",
            ],
        },
    }

    json_result = {
        "analysis_type": "economy_state",
        "analysis_content": result["analysis_content"],
        "analysis_timestamp": result["analysis_timestamp"],
        "analysis_date": result["analysis_date"],
        "analysis_time": result["analysis_time"],
        "model_name": result["model_name"],
        "personality": result["personality"],
        "data_sources": result["data_sources"],
        "dagster_run_id": context.run_id,
        "dagster_asset_key": str(context.asset_key),
    }

    context.log.info("Writing economy state analysis to database...")
    md.write_results_to_table(
        [json_result],
        output_table="economy_state_analysis",
        if_exists="append",
        context=context,
    )

    analysis_summary = extract_economy_state_summary(result["analysis_content"])

    result_metadata = {
        "analysis_completed": True,
        "analysis_timestamp": result["analysis_timestamp"],
        "model_name": result["model_name"],
        "personality": result["personality"],
        "output_table": "economy_state_analysis",
        "records_written": 1,
        "data_sources": result["data_sources"],
        "analysis_summary": analysis_summary,
        "analysis_preview": result["analysis_content"][:500]
        if result["analysis_content"]
        else "",
        "token_usage": token_usage,
        "provider": economic_analysis.provider,
    }

    context.log.info(f"Economy state analysis complete: {result_metadata}")
    return dg.MaterializeResult(metadata=result_metadata)
```

This asset demonstrates several key integration points:
- **Dependencies**: Explicitly declares upstream data dependencies using `deps`
- **Resource injection**: Receives both the database resource (`md`) and the DSPy resource (`economic_analysis`)
- **Optimized model loading**: Checks for optimized models from GCS before falling back to baseline
- **Token tracking**: Monitors LLM usage for cost management
- **Result storage**: Persists analysis results with full metadata including Dagster run IDs

### Pattern 3: Dependency Management

Dagster's asset dependency system ensures that AI analysis only runs when upstream data is ready. The dependency graph is automatically visualized in the Dagster UI, making it easy to understand data flow and debug issues.

```80:108:macro_agents/src/macro_agents/definitions.py
defs = dg.Definitions(
    assets=[
        replication_assets,
        full_dbt_assets,
        us_sector_etfs_raw,
        currency_etfs_raw,
        major_indices_raw,
        fixed_income_etfs_raw,
        global_markets_raw,
        energy_commodities_raw,
        input_commodities_raw,
        agriculture_commodities_raw,
        fred_raw,
        treasury_yields_raw,
        housing_inventory_raw,
        housing_pulse_raw,
        financial_conditions_index,
        fci_weights_config,
        analyze_economy_state,
        analyze_asset_class_relationships,
        generate_investment_recommendations,
        backtest_analyze_economy_state,
        backtest_analyze_asset_class_relationships,
        backtest_generate_investment_recommendations,
        evaluate_backtest_recommendations,
        prepare_optimization_training_data,
        optimize_dspy_modules,
        promote_optimized_model_to_production,
    ],
```

All assets are registered in a central `Definitions` object. Dagster automatically builds the dependency graph from the `deps` declarations, ensuring that `analyze_economy_state` only runs after its upstream dbt models are materialized.

### Pattern 4: Configuration and Scheduling

Dagster schedules can pass configuration to assets, enabling parameterized AI analysis runs. This is particularly useful for running the same analysis with different "personalities" or model configurations.

```16:36:macro_agents/src/macro_agents/defs/schedules.py
monthly_economic_analysis_schedule_skeptical = ScheduleDefinition(
    name="monthly_economic_analysis_schedule_skeptical",
    cron_schedule="0 9 1-7 * 0",
    execution_timezone="America/New_York",
    job_name="monthly_economic_analysis_job_skeptical",
    description="Monthly economic analysis pipeline (skeptical/bearish) on first Sunday of each month at 9 AM EST",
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

## Practical Examples

### Example 1: Economic State Analysis Pipeline

The economic state analysis demonstrates how DSPy signatures structure LLM interactions. The signature defines clear input and output fields with detailed descriptions that guide the LLM's behavior.

```24:79:macro_agents/src/macro_agents/defs/agents/economy_state_analyzer.py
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
        2. Key Economic Indicators Analysis:
           - GDP growth trends and outlook
           - Inflation levels and trajectory (CPI, PCE, core inflation)
           - Employment metrics (unemployment rate, job growth, labor force participation)
           - Interest rates and monetary policy stance
           - Consumer sentiment and spending indicators
           - Housing market indicators
           - Manufacturing and services PMI
        3. Commodity Market Analysis:
           - Energy commodity trends (oil, gas, coal) and implications for economic activity
           - Industrial/input commodity prices (metals, materials) and manufacturing signals
           - Agricultural commodity prices and food inflation pressures
           - Commodity price trends as leading indicators of economic activity
           - Supply chain and cost pressure signals from commodity markets
        4. Leading Indicators Assessment:
           - Yield curve analysis (normal, flat, inverted)
           - Credit spreads and financial conditions
           - Business confidence indicators
           - Leading economic index components
           - Commodity price momentum as economic signals
        5. Economic Cycle Phase Characteristics:
           - Current phase identification with supporting evidence
           - Phase duration and typical progression patterns
           - Key indicators suggesting phase transitions
           - Commodity cycle alignment with economic cycle
        6. Risk Factors (skeptical: emphasize risks, neutral: balanced, bullish: acknowledge but minimize):
           - Economic imbalances or vulnerabilities
           - Potential inflection points
           - External risks (geopolitical, trade, etc.)
           - Commodity price shocks and their economic impact
        
        Personality Guidelines:
        - SKEPTICAL/BEARISH: Emphasize downside risks, vulnerabilities, potential recessions, negative indicators. Be cautious and highlight what could go wrong. Focus on defensive positioning.
        - NEUTRAL: Provide balanced, objective analysis weighing both positive and negative factors equally. Avoid extreme positions.
        - BULLISH/HOPEFUL: Emphasize opportunities, positive trends, resilience, and upside potential. Highlight strengths and growth prospects. Focus on expansionary positioning.
        
        Focus on quantitative metrics, trends, and leading indicators including commodity markets to provide a clear assessment of the current economic state from the specified perspective."""
    )
```

The signature's detailed output description acts as a structured prompt, ensuring consistent analysis format across runs. The personality parameter allows the same module to produce different analytical perspectives without code changes.

### Example 2: Model Optimization Workflow

One of the most powerful aspects of combining DSPy with Dagster is the ability to optimize models using historical backtest data, then promote improved versions to production—all within the same orchestration framework.

```289:360:macro_agents/src/macro_agents/defs/agents/backtest_optimizer.py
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

    # Update economic analysis resource provider and model name if needed
    if (
        economic_analysis.provider != config.model_provider
        or economic_analysis.model_name != config.model_name
    ):
        economic_analysis.provider = config.model_provider
        economic_analysis.model_name = config.model_name
        economic_analysis.setup_for_execution(context)

    results = {}

    # Prepare training data
    date_filter = ""
    if config.backtest_date_start:
        date_filter += f" AND backtest_date >= '{config.backtest_date_start}'"
    if config.backtest_date_end:
        date_filter += f" AND backtest_date <= '{config.backtest_date_end}'"

    # Get evaluation results for training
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
        {date_filter}
    ORDER BY backtest_date DESC
    """

    eval_df = md.execute_query(eval_query, read_only=True)
    context.log.info(f"Found {len(eval_df)} evaluation records for training")

    if len(eval_df) < config.min_examples:
        raise ValueError(
            f"Insufficient training data: {len(eval_df)} examples found, "
            f"minimum {config.min_examples} required for provider {config.model_provider} and model {config.model_name}"
        )
```

This asset demonstrates a complete MLOps workflow:
1. **Data preparation**: Queries historical backtest evaluations to create training examples
2. **Optimization**: Uses DSPy's MIPROv2 optimizer to improve prompts automatically
3. **Evaluation**: Compares optimized models against baselines
4. **Versioning**: Saves improved models to GCS with metadata tracking
5. **Promotion**: A separate asset promotes models to production when they meet improvement thresholds

The entire process is tracked in Dagster, providing full observability into model evolution over time.

### Example 3: Backtesting and Evaluation

The project includes a comprehensive backtesting system that runs historical analysis and evaluates recommendation accuracy. Backtest assets use snapshot tables to ensure point-in-time correctness, and evaluation assets calculate metrics like recommendation accuracy at 1-month, 3-month, and 6-month horizons. This creates a feedback loop where optimization assets can learn from past performance.

## Benefits and Lessons Learned

### Benefits

**Reproducibility**: Every analysis run is recorded with full metadata—model version, input data versions, configuration, and results. This makes it easy to reproduce any analysis or debug issues.

**Observability**: Dagster's UI provides a complete view of the pipeline. You can see which assets ran, how long they took, token usage, and any errors. This is crucial for understanding AI pipeline behavior.

**Versioning**: Model versions are tracked in the database, and optimized models are stored in GCS. The system automatically loads the best available model for each analysis, with fallback to baseline.

**Testing**: DSPy modules can be tested independently, and Dagster assets can be tested with mock resources. This enables proper CI/CD for AI pipelines.

**Cost Management**: Token usage is tracked for every LLM call, enabling cost attribution and optimization. The system can automatically switch to cheaper models for non-critical analyses.

### Challenges

**Token Tracking**: Extracting accurate token counts from different LLM providers requires provider-specific logic. We implemented a unified tracking system that works across OpenAI, Gemini, and Anthropic.

**Model Versioning**: Managing optimized model artifacts requires careful coordination between DuckDB (metadata), GCS (artifacts), and Dagster (orchestration). We created a model versions table that serves as the source of truth.

**Cost Management**: LLM calls can be expensive, especially during optimization. We implemented caching, model selection logic, and cost tracking to keep expenses under control.

**Non-Determinism**: LLM outputs are non-deterministic, which can make debugging challenging. We address this by storing full analysis content, using structured outputs where possible, and running multiple personality perspectives for comparison.

### Best Practices

1. **Use structured signatures**: Detailed DSPy signatures with clear input/output descriptions produce more consistent results than ad-hoc prompts.

2. **Track everything**: Store full analysis content, metadata, and token usage. You'll need it for debugging, optimization, and auditing.

3. **Version models explicitly**: Don't rely on "latest" models. Track versions explicitly and promote them through a controlled process.

4. **Test with backtests**: Historical backtesting provides a realistic test environment that catches issues before production.

5. **Monitor costs**: Track token usage at the asset level and set up alerts for unexpected spikes.

## Conclusion

Combining Dagster and DSPy creates a powerful framework for building production AI pipelines. Dagster provides the orchestration, observability, and dependency management that AI workflows need, while DSPy provides the structured, optimizable LLM interactions that make AI agents reliable and maintainable.

The key insight is treating AI analysis as first-class data assets. This enables versioning, testing, and optimization workflows that are familiar to data engineers but often missing from AI projects. The result is AI pipelines that are as reliable and maintainable as traditional data pipelines.

As LLMs become more central to data applications, frameworks that bridge data engineering and AI development will become increasingly important. Dagster and DSPy together provide a solid foundation for this new class of applications.

For those interested in exploring this approach, the project is open source and available on GitHub. The patterns demonstrated here can be adapted to other domains where structured AI analysis is needed—from financial analysis to content moderation to data quality checks.

