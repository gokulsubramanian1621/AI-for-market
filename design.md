# Design Document: Agricultural Commodity Forecasting Platform

## Overview

The Agricultural Commodity Forecasting Platform is a distributed, cloud-native system that combines data engineering, machine learning, and mathematical optimization to provide actionable crop yield and price forecasts for food retailers. The platform follows a layered architecture with clear separation between data ingestion, processing, ML inference, optimization, and presentation layers.

The system is designed for horizontal scalability, supporting petabyte-scale data processing and thousands of concurrent users. It emphasizes explainability and causal reasoning to build trust with procurement teams who make multi-million dollar purchasing decisions.

## Architecture

### High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         External Data Sources                    │
│  (Weather APIs, Satellite Imagery, Market Data, Soil Sensors)   │
└────────────────────────┬────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                      Ingestion Layer                             │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐         │
│  │ Airflow DAGs │  │  Validators  │  │ Error Handler│         │
│  └──────────────┘  └──────────────┘  └──────────────┘         │
└────────────────────────┬────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                      Data Lake (S3)                              │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐         │
│  │   Raw Zone   │  │Processed Zone│  │ Feature Zone │         │
│  │ (Partitioned)│  │ (Partitioned)│  │   (Feast)    │         │
│  └──────────────┘  └──────────────┘  └──────────────┘         │
└────────────────────────┬────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Processing Layer                              │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐         │
│  │ Spark Jobs   │  │Index Computer│  │ Data Fusion  │         │
│  │ (NDVI, EVI)  │  │(Soil, GDD)   │  │   Pipeline   │         │
│  └──────────────┘  └──────────────┘  └──────────────┘         │
└────────────────────────┬────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                      ML Pipeline                                 │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐         │
│  │Model Training│  │Model Registry│  │Model Serving │         │
│  │  (PyTorch)   │  │  (MLflow)    │  │  (KServe)    │         │
│  └──────────────┘  └──────────────┘  └──────────────┘         │
└────────────────────────┬────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                  Optimization Engine                             │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐         │
│  │ PuLP Solver  │  │  Constraint  │  │ Sensitivity  │         │
│  │              │  │   Manager    │  │   Analysis   │         │
│  └──────────────┘  └──────────────┘  └──────────────┘         │
└────────────────────────┬────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                    API Backend (FastAPI)                         │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐         │
│  │  Forecast    │  │Optimization  │  │    Alert     │         │
│  │  Endpoints   │  │  Endpoints   │  │  Endpoints   │         │
│  └──────────────┘  └──────────────┘  └──────────────┘         │
└────────────────────────┬────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                  Dashboard (React + Mapbox)                      │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐         │
│  │  Map View    │  │  Charts      │  │   Alerts     │         │
│  │  (Mapbox GL) │  │  (D3.js)     │  │   Panel      │         │
│  └──────────────┘  └──────────────┘  └──────────────┘         │
└─────────────────────────────────────────────────────────────────┘
```

### Component Interaction Flow

1. **Data Ingestion**: Airflow DAGs run on schedule (hourly for weather, daily for satellite, real-time for prices)
2. **Validation**: Incoming data validated against JSON schemas, malformed data quarantined
3. **Storage**: Valid data written to S3 with Hive-style partitioning (year=2024/month=01/day=15/region=us-midwest/)
4. **Processing**: Spark jobs compute vegetation indices, soil metrics, and growing degree days
5. **Feature Engineering**: Processed data materialized in Feast feature store with point-in-time correctness
6. **Model Training**: Scheduled training jobs pull features, train models, evaluate on holdout sets
7. **Model Serving**: KServe deploys models as REST endpoints with auto-scaling
8. **Optimization**: PuLP solver receives forecasts and constraints, returns optimal procurement plan
9. **API Layer**: FastAPI aggregates results, applies business logic, enforces auth
10. **Dashboard**: React app fetches data via API, renders interactive visualizations

### Technology Stack

- **Orchestration**: Apache Airflow 2.7+
- **Data Lake**: AWS S3 (or GCS) with Parquet format
- **Processing**: Apache Spark 3.4+ on Kubernetes (Spark Operator)
- **Feature Store**: Feast 0.35+
- **ML Framework**: PyTorch 2.1+, scikit-learn 1.3+
- **Model Registry**: MLflow 2.9+
- **Model Serving**: KServe 0.11+ on Kubernetes
- **Optimization**: PuLP 2.7+ with CBC solver
- **API**: FastAPI 0.104+, Pydantic 2.5+
- **Database**: PostgreSQL 15+ (metadata, user data, alerts)
- **Cache**: Redis 7+ (API responses, session data)
- **Frontend**: React 18+, TypeScript 5+, Mapbox GL JS 3+, D3.js 7+
- **Auth**: Auth0 or Keycloak (OAuth2/OIDC)
- **Monitoring**: Prometheus, Grafana, Jaeger (distributed tracing)
- **Infrastructure**: Kubernetes 1.28+, Terraform for IaC

## Components and Interfaces

### 1. Ingestion Layer

**Responsibilities**:
- Schedule and execute data collection from external APIs
- Validate incoming data against schemas
- Handle retries and error logging
- Write validated data to Data Lake

**Key Classes**:

```python
class DataSource:
    """Abstract base for data sources"""
    source_id: str
    api_endpoint: str
    auth_config: Dict[str, Any]
    
    def fetch_data(self, start_date: date, end_date: date) -> RawData
    def validate_schema(self, data: RawData) -> ValidationResult

class WeatherDataSource(DataSource):
    """Fetches weather data from NOAA, OpenWeather, etc."""
    def fetch_data(self, start_date: date, end_date: date) -> RawData
    
class SatelliteDataSource(DataSource):
    """Fetches satellite imagery from Sentinel, Landsat, etc."""
    def fetch_data(self, start_date: date, end_date: date) -> RawData

class MarketDataSource(DataSource):
    """Fetches commodity prices from CME, ICE, etc."""
    def fetch_data(self, start_date: date, end_date: date) -> RawData

class IngestionPipeline:
    """Orchestrates data ingestion"""
    sources: List[DataSource]
    validator: DataValidator
    storage: DataLakeWriter
    
    def run_ingestion(self, source_id: str, date_range: DateRange) -> IngestionResult
    def handle_validation_failure(self, data: RawData, errors: List[ValidationError]) -> None
    def retry_with_backoff(self, source: DataSource, max_retries: int = 3) -> RawData
```

**Interfaces**:
- Input: External API responses (JSON, XML, GeoTIFF)
- Output: Parquet files in S3 (raw zone)
- Configuration: Airflow DAG definitions, source credentials in Secrets Manager

### 2. Data Lake

**Responsibilities**:
- Store raw, processed, and feature data
- Provide efficient querying by date and region
- Enforce data retention policies
- Support versioning and immutability

**Storage Layout**:
```
s3://agri-forecast-data/
├── raw/
│   ├── weather/year=2024/month=01/day=15/region=us-midwest/data.parquet
│   ├── satellite/year=2024/month=01/day=15/region=us-midwest/data.parquet
│   └── prices/year=2024/month=01/day=15/commodity=corn/data.parquet
├── processed/
│   ├── indices/year=2024/month=01/day=15/region=us-midwest/ndvi.parquet
│   └── features/year=2024/month=01/day=15/region=us-midwest/features.parquet
└── models/
    ├── yield_forecast_v1.2.3/
    └── price_forecast_v2.0.1/
```

**Key Classes**:

```python
class DataLakeWriter:
    """Writes data to S3 with partitioning"""
    bucket: str
    zone: str  # raw, processed, features
    
    def write_partitioned(self, data: DataFrame, partition_cols: List[str]) -> WriteResult
    def enforce_immutability(self, path: str) -> bool

class DataLakeReader:
    """Reads data from S3 with predicate pushdown"""
    bucket: str
    
    def read_by_date_range(self, zone: str, start: date, end: date) -> DataFrame
    def read_by_region(self, zone: str, region: str) -> DataFrame
```

### 3. Processing Layer

**Responsibilities**:
- Compute vegetation indices (NDVI, EVI) from satellite imagery
- Calculate soil moisture percentiles
- Compute growing degree days from weather data
- Fuse multi-source data into unified feature sets

**Key Classes**:

```python
class VegetationIndexComputer:
    """Computes NDVI and EVI from satellite bands"""
    def compute_ndvi(self, red_band: Array, nir_band: Array) -> Array
    def compute_evi(self, red: Array, nir: Array, blue: Array) -> Array
    def aggregate_to_field_level(self, index_raster: Array, field_boundaries: GeoDataFrame) -> DataFrame

class SoilMoistureComputer:
    """Computes soil moisture metrics"""
    def compute_percentile(self, current: float, historical: Array) -> float
    def aggregate_by_region(self, soil_data: DataFrame) -> DataFrame

class GrowingDegreeDayComputer:
    """Computes GDD for crop development tracking"""
    def compute_gdd(self, temp_min: float, temp_max: float, base_temp: float = 10.0) -> float
    def accumulate_gdd(self, daily_gdd: Series) -> Series

class DataFusionPipeline:
    """Combines multi-source data into feature sets"""
    def join_spatial_temporal(self, datasets: List[DataFrame]) -> DataFrame
    def handle_missing_data(self, df: DataFrame) -> DataFrame
    def write_to_feature_store(self, features: DataFrame) -> None
```

**Spark Job Structure**:
- Jobs run daily (or more frequently during growing season)
- Use Spark DataFrame API for distributed processing
- Leverage Spark's spatial libraries (GeoSpark/Sedona) for geospatial joins
- Write results to both S3 (processed zone) and Feast (feature store)

### 4. ML Pipeline

**Responsibilities**:
- Train yield and price forecasting models
- Evaluate model performance
- Register and version models
- Serve models for real-time inference
- Retrain models on schedule

**Key Classes**:

```python
class YieldForecastModel:
    """Neural network for crop yield prediction"""
    def __init__(self, input_dim: int, hidden_dims: List[int]):
        # PyTorch model architecture
        self.encoder = nn.Sequential(...)
        self.decoder = nn.Sequential(...)
    
    def forward(self, features: Tensor) -> Tuple[Tensor, Tensor]:
        # Returns (mean_prediction, std_prediction) for uncertainty
        pass
    
    def train_step(self, batch: Dict[str, Tensor]) -> float:
        pass

class PriceForecastModel:
    """Causal model for price prediction"""
    def __init__(self, supply_model: YieldForecastModel):
        self.supply_model = supply_model
        self.price_network = nn.Sequential(...)
        self.causal_decomposer = CausalDecomposer()
    
    def forward(self, features: Tensor) -> Dict[str, Tensor]:
        # Returns {total_price, supply_component, speculation_component}
        pass
    
    def decompose_price_drivers(self, prediction: Tensor) -> Dict[str, float]:
        pass

class ModelTrainer:
    """Orchestrates model training"""
    feature_store: FeastClient
    model_registry: MLflowClient
    
    def fetch_training_data(self, entity_df: DataFrame) -> DataFrame
    def train_model(self, model: nn.Module, train_data: DataLoader) -> TrainingResult
    def evaluate_model(self, model: nn.Module, test_data: DataLoader) -> EvaluationMetrics
    def register_model(self, model: nn.Module, metrics: EvaluationMetrics) -> ModelVersion

class ModelServer:
    """Serves models via KServe"""
    def load_model(self, model_uri: str) -> nn.Module
    def predict(self, features: Dict[str, Any]) -> PredictionResult
    def explain_prediction(self, features: Dict[str, Any]) -> ExplanationResult
```

**Model Architecture Details**:

**Yield Forecast Model**:
- Input: Time series of vegetation indices, weather, soil moisture (90-day window)
- Architecture: 1D CNN for temporal feature extraction + LSTM + Dense layers
- Output: Mean and std deviation for probabilistic forecast
- Loss: Negative log-likelihood (Gaussian)
- Training: 80/10/10 train/val/test split, early stopping on validation loss

**Price Forecast Model**:
- Input: Yield forecasts, historical prices, market sentiment, macroeconomic indicators
- Architecture: Two-stage model
  - Stage 1: Supply-driven price component (yield → price mapping)
  - Stage 2: Speculation component (residual modeling with attention mechanism)
- Output: Price forecast + causal decomposition
- Loss: Weighted MSE + causal regularization term
- Training: Rolling window validation (train on years t-5 to t-1, test on year t)

### 5. Optimization Engine

**Responsibilities**:
- Formulate procurement optimization problem
- Solve for optimal purchase quantities and timing
- Provide sensitivity analysis
- Handle constraints (budget, inventory, delivery)

**Key Classes**:

```python
class ProcurementOptimizer:
    """Solves procurement optimization problem"""
    solver: pulp.LpSolver
    
    def formulate_problem(self, 
                         forecasts: Dict[str, PriceForecast],
                         constraints: ProcurementConstraints) -> pulp.LpProblem:
        """
        Minimize: sum(quantity[c,t] * price_forecast[c,t] for c in commodities, t in time_periods)
        Subject to:
        - Inventory constraints: inventory[c,t] >= min_inventory[c]
        - Budget constraints: sum(purchases[t]) <= budget[t]
        - Delivery constraints: purchases[c,t] <= max_delivery[c,t]
        - Inventory dynamics: inventory[c,t+1] = inventory[c,t] + purchases[c,t] - demand[c,t]
        """
        pass
    
    def solve(self, problem: pulp.LpProblem) -> OptimizationResult
    def sensitivity_analysis(self, problem: pulp.LpProblem, result: OptimizationResult) -> SensitivityReport

class ProcurementConstraints:
    """Encapsulates optimization constraints"""
    min_inventory: Dict[str, float]
    max_inventory: Dict[str, float]
    budget_per_period: Dict[int, float]
    max_delivery_per_period: Dict[Tuple[str, int], float]
    demand_forecast: Dict[Tuple[str, int], float]

class OptimizationResult:
    """Optimization solution"""
    purchase_plan: Dict[Tuple[str, int], float]  # (commodity, time_period) -> quantity
    total_cost: float
    objective_value: float
    solver_status: str
    
class SensitivityReport:
    """Sensitivity analysis results"""
    shadow_prices: Dict[str, float]  # Marginal value of relaxing each constraint
    parameter_ranges: Dict[str, Tuple[float, float]]  # Valid ranges for parameters
```

**Optimization Formulation**:
- Decision variables: Purchase quantities for each commodity and time period
- Objective: Minimize total cost over planning horizon (typically 6 months)
- Constraints: Inventory bounds, budget limits, delivery capacity, demand satisfaction
- Solver: CBC (open-source) or Gurobi (commercial, faster for large problems)

### 6. API Backend

**Responsibilities**:
- Expose REST endpoints for forecasts, optimization, alerts
- Handle authentication and authorization
- Enforce rate limiting
- Aggregate data from ML and optimization services
- Generate explanations

**Key Endpoints**:

```python
# FastAPI route definitions

@app.get("/api/v1/forecasts/yield")
async def get_yield_forecast(
    commodity: str,
    region: str,
    horizon_days: int = 90,
    auth: User = Depends(get_current_user)
) -> YieldForecastResponse:
    """
    Returns yield forecast with confidence intervals
    """
    pass

@app.get("/api/v1/forecasts/price")
async def get_price_forecast(
    commodity: str,
    horizon_months: int = 3,
    auth: User = Depends(get_current_user)
) -> PriceForecastResponse:
    """
    Returns price forecast with causal decomposition
    """
    pass

@app.post("/api/v1/optimization/procurement")
async def optimize_procurement(
    request: OptimizationRequest,
    auth: User = Depends(get_current_user)
) -> OptimizationResponse:
    """
    Returns optimal procurement plan
    """
    pass

@app.post("/api/v1/alerts")
async def create_alert(
    alert: AlertConfig,
    auth: User = Depends(get_current_user)
) -> AlertResponse:
    """
    Creates a new alert configuration
    """
    pass

@app.get("/api/v1/explanations/{forecast_id}")
async def get_explanation(
    forecast_id: str,
    auth: User = Depends(get_current_user)
) -> ExplanationResponse:
    """
    Returns natural language explanation for a forecast
    """
    pass
```

**Response Models**:

```python
class YieldForecastResponse(BaseModel):
    commodity: str
    region: str
    forecast_date: date
    predictions: List[YieldPrediction]  # One per time step
    confidence_interval_95: Tuple[float, float]
    historical_comparison: Dict[str, float]
    
class YieldPrediction(BaseModel):
    date: date
    yield_tons_per_hectare: float
    confidence_lower: float
    confidence_upper: float

class PriceForecastResponse(BaseModel):
    commodity: str
    forecast_date: date
    predictions: List[PricePrediction]
    causal_decomposition: CausalDecomposition
    
class PricePrediction(BaseModel):
    date: date
    price_usd_per_ton: float
    confidence_lower: float
    confidence_upper: float

class CausalDecomposition(BaseModel):
    supply_driven_component: float  # Price change due to yield forecasts
    speculation_component: float    # Price change due to market sentiment
    top_factors: List[Factor]
    
class Factor(BaseModel):
    name: str
    impact_percent: float
    description: str

class OptimizationResponse(BaseModel):
    purchase_plan: List[PurchaseRecommendation]
    total_cost_usd: float
    cost_savings_vs_baseline: float
    sensitivity_analysis: SensitivityReport
    
class PurchaseRecommendation(BaseModel):
    commodity: str
    purchase_date: date
    quantity_tons: float
    estimated_price_usd_per_ton: float
    rationale: str

class ExplanationResponse(BaseModel):
    forecast_id: str
    summary: str  # Natural language summary
    top_factors: List[Factor]
    supporting_data: Dict[str, Any]
    visualizations: List[VisualizationSpec]
```

### 7. Dashboard

**Responsibilities**:
- Render interactive map with regional forecasts
- Display charts and time series
- Handle user interactions (filtering, drilling down)
- Show alerts and notifications
- Support natural language queries

**Key Components**:

```typescript
// React component structure

interface DashboardProps {
  user: User;
  initialRegion?: string;
}

const Dashboard: React.FC<DashboardProps> = ({ user, initialRegion }) => {
  return (
    <Layout>
      <Header user={user} />
      <MapView region={initialRegion} />
      <ForecastPanel />
      <AlertsPanel />
      <QueryInterface />
    </Layout>
  );
};

const MapView: React.FC<{ region?: string }> = ({ region }) => {
  // Mapbox GL map with choropleth layers for yield forecasts
  // Click handlers to drill down into regions
  return <Map ... />;
};

const ForecastPanel: React.FC = () => {
  // D3.js charts for time series forecasts
  // Confidence interval bands
  // Historical comparison overlays
  return <Panel ... />;
};

const AlertsPanel: React.FC = () => {
  // List of active alerts
  // Snooze/dismiss actions
  // Alert configuration UI
  return <Panel ... />;
};

const QueryInterface: React.FC = () => {
  // Natural language input box
  // Query suggestions
  // Response rendering (text + visualizations)
  return <Panel ... />;
};
```

**Visualization Specifications**:
- Map: Mapbox GL with custom choropleth layers (yield anomalies color-coded)
- Time series: D3.js line charts with confidence bands
- Price decomposition: Stacked area chart showing supply vs speculation components
- Optimization results: Gantt chart showing purchase timing recommendations

## Data Models

### Database Schema (PostgreSQL)

```sql
-- Users and authentication
CREATE TABLE users (
    user_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email VARCHAR(255) UNIQUE NOT NULL,
    role VARCHAR(50) NOT NULL CHECK (role IN ('Admin', 'Analyst', 'Viewer')),
    organization_id UUID NOT NULL,
    created_at TIMESTAMP DEFAULT NOW(),
    last_login TIMESTAMP
);

CREATE TABLE organizations (
    organization_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL,
    subscription_tier VARCHAR(50) NOT NULL,
    created_at TIMESTAMP DEFAULT NOW()
);

-- Forecasts metadata (actual forecast data in S3/cache)
CREATE TABLE forecasts (
    forecast_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    forecast_type VARCHAR(50) NOT NULL CHECK (forecast_type IN ('yield', 'price')),
    commodity VARCHAR(100) NOT NULL,
    region VARCHAR(100) NOT NULL,
    forecast_date DATE NOT NULL,
    horizon_days INT NOT NULL,
    model_version VARCHAR(50) NOT NULL,
    s3_path VARCHAR(500) NOT NULL,
    created_at TIMESTAMP DEFAULT NOW(),
    created_by UUID REFERENCES users(user_id)
);

CREATE INDEX idx_forecasts_lookup ON forecasts(commodity, region, forecast_date);

-- Alerts configuration
CREATE TABLE alerts (
    alert_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID REFERENCES users(user_id),
    alert_type VARCHAR(50) NOT NULL CHECK (alert_type IN ('price_threshold', 'yield_anomaly', 'forecast_change')),
    commodity VARCHAR(100) NOT NULL,
    region VARCHAR(100),
    condition JSONB NOT NULL,  -- Flexible condition specification
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT NOW(),
    last_triggered TIMESTAMP
);

-- Alert triggers (audit log)
CREATE TABLE alert_triggers (
    trigger_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    alert_id UUID REFERENCES alerts(alert_id),
    triggered_at TIMESTAMP DEFAULT NOW(),
    condition_met JSONB NOT NULL,
    notification_sent BOOLEAN DEFAULT FALSE
);

-- Optimization runs
CREATE TABLE optimization_runs (
    run_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID REFERENCES users(user_id),
    constraints JSONB NOT NULL,
    result JSONB NOT NULL,
    total_cost_usd DECIMAL(15, 2),
    created_at TIMESTAMP DEFAULT NOW()
);

-- Audit log
CREATE TABLE audit_log (
    log_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID REFERENCES users(user_id),
    action VARCHAR(100) NOT NULL,
    resource_type VARCHAR(100) NOT NULL,
    resource_id VARCHAR(255),
    timestamp TIMESTAMP DEFAULT NOW(),
    ip_address INET,
    user_agent TEXT
);

CREATE INDEX idx_audit_log_user ON audit_log(user_id, timestamp);
CREATE INDEX idx_audit_log_resource ON audit_log(resource_type, resource_id);
```

### Feature Store Schema (Feast)

```python
# Feast feature definitions

from feast import Entity, Feature, FeatureView, Field, FileSource
from feast.types import Float32, Int64, String
from datetime import timedelta

# Entities
region_entity = Entity(
    name="region",
    join_keys=["region_id"],
    description="Geographic region (county or state)"
)

commodity_entity = Entity(
    name="commodity",
    join_keys=["commodity_id"],
    description="Agricultural commodity"
)

# Feature views
vegetation_features = FeatureView(
    name="vegetation_indices",
    entities=[region_entity],
    schema=[
        Field(name="ndvi_mean", dtype=Float32),
        Field(name="ndvi_std", dtype=Float32),
        Field(name="evi_mean", dtype=Float32),
        Field(name="evi_percentile_90", dtype=Float32),
    ],
    source=FileSource(path="s3://agri-forecast-data/features/vegetation/"),
    ttl=timedelta(days=7)
)

weather_features = FeatureView(
    name="weather_metrics",
    entities=[region_entity],
    schema=[
        Field(name="gdd_accumulated", dtype=Float32),
        Field(name="precipitation_mm", dtype=Float32),
        Field(name="temp_mean_celsius", dtype=Float32),
        Field(name="drought_index", dtype=Float32),
    ],
    source=FileSource(path="s3://agri-forecast-data/features/weather/"),
    ttl=timedelta(days=1)
)

soil_features = FeatureView(
    name="soil_metrics",
    entities=[region_entity],
    schema=[
        Field(name="soil_moisture_percentile", dtype=Float32),
        Field(name="soil_temp_celsius", dtype=Float32),
    ],
    source=FileSource(path="s3://agri-forecast-data/features/soil/"),
    ttl=timedelta(days=7)
)

price_features = FeatureView(
    name="market_prices",
    entities=[commodity_entity],
    schema=[
        Field(name="spot_price_usd", dtype=Float32),
        Field(name="futures_1m_usd", dtype=Float32),
        Field(name="futures_3m_usd", dtype=Float32),
        Field(name="volatility_30d", dtype=Float32),
    ],
    source=FileSource(path="s3://agri-forecast-data/features/prices/"),
    ttl=timedelta(hours=1)
)
```

### Data Flow

1. **Ingestion → Data Lake**: Raw data written as Parquet with Snappy compression
2. **Data Lake → Processing**: Spark reads partitioned data, applies transformations
3. **Processing → Feature Store**: Feast materializes features with point-in-time correctness
4. **Feature Store → ML Training**: Training jobs fetch historical features for model training
5. **Feature Store → ML Serving**: Real-time inference fetches latest features
6. **ML Serving → API**: API aggregates predictions and adds business logic
7. **API → Dashboard**: Frontend fetches data via REST, caches in browser



## Correctness Properties

A property is a characteristic or behavior that should hold true across all valid executions of a system—essentially, a formal statement about what the system should do. Properties serve as the bridge between human-readable specifications and machine-verifiable correctness guarantees.

### Data Ingestion Properties

**Property 1: Scheduled ingestion pulls from configured APIs**
*For any* configured API source and scheduled time, when the ingestion job runs, data should be successfully pulled from that API.
**Validates: Requirements 1.1**

**Property 2: Data validation against schemas**
*For any* incoming data and predefined schema, the validation result should correctly identify whether the data conforms to the schema.
**Validates: Requirements 1.2**

**Property 3: Validation failure handling**
*For any* data that fails validation, an error should be logged and an alert should be sent to administrators.
**Validates: Requirements 1.3**

**Property 4: Valid data storage with partitioning**
*For any* valid data with date and region metadata, when stored in the Data Lake, it should be located in the correct partition path (year/month/day/region).
**Validates: Requirements 1.4**

**Property 5: Retry with exponential backoff**
*For any* API that returns failure responses, the ingestion layer should retry up to 3 times with exponentially increasing delays between attempts.
**Validates: Requirements 1.6**

### Data Lake Properties

**Property 6: Partitioning structure correctness**
*For any* data written to the Data Lake, the storage path should follow the partitioning scheme (date and region) and the data should be retrievable using those partition keys.
**Validates: Requirements 2.2**

**Property 7: Zone separation**
*For any* data written to a specific zone (raw, processed, or features), it should remain in that zone and not appear in other zones.
**Validates: Requirements 2.3**

**Property 8: Raw data immutability**
*For any* data written to the raw zone, subsequent attempts to overwrite or modify that data should be rejected.
**Validates: Requirements 2.4**

**Property 9: Query by date range and region**
*For any* date range and geographic bounding box query, the returned data should include all and only the data within those bounds.
**Validates: Requirements 2.5**

### Processing Layer Properties

**Property 10: NDVI computation correctness**
*For any* satellite imagery with red and NIR bands, the computed NDVI should equal (NIR - Red) / (NIR + Red), handling edge cases where the denominator is zero.
**Validates: Requirements 3.1**

**Property 11: EVI computation correctness**
*For any* satellite imagery with red, NIR, and blue bands, the computed EVI should follow the standard EVI formula with correct coefficients.
**Validates: Requirements 3.2**

**Property 12: Soil moisture percentile calculation**
*For any* current soil moisture value and historical distribution, the computed percentile should correctly represent the rank of the current value in the distribution.
**Validates: Requirements 3.3**

**Property 13: Growing degree days calculation**
*For any* daily temperature data (min and max), the computed GDD should correctly apply the formula: max(0, (temp_max + temp_min)/2 - base_temp).
**Validates: Requirements 3.4**

**Property 14: Field-level aggregation**
*For any* raster index data and field boundaries, the aggregated field-level values should be computed as the mean of all pixels within each field boundary.
**Validates: Requirements 3.5**

**Property 15: Feature store persistence**
*For any* computed indices, they should be stored in the Feature Store and be retrievable using the appropriate entity keys (region, date).
**Validates: Requirements 3.6**

### ML Pipeline Properties

**Property 16: Feature retrieval for training**
*For any* training job with specified entity keys and time ranges, the ML Pipeline should retrieve the corresponding features from the Feature Store.
**Validates: Requirements 4.1**

**Property 17: Model evaluation on test data**
*For any* trained model, it should be evaluated on held-out test data and produce evaluation metrics (MAE, RMSE, etc.).
**Validates: Requirements 4.3**

**Property 18: Model registration based on quality thresholds**
*For any* trained model, it should be registered in the Model Registry if and only if its evaluation metrics meet the predefined quality thresholds.
**Validates: Requirements 4.4**

### Forecasting Properties

**Property 19: Yield forecast aggregation level**
*For any* yield forecast request, the predictions should be aggregated to county or state level, not finer resolutions.
**Validates: Requirements 5.1**

**Property 20: Yield forecast input incorporation**
*For any* yield forecast, the model should incorporate weather patterns, vegetation indices, and soil conditions as input features.
**Validates: Requirements 5.3**

**Property 21: Yield forecast confidence intervals**
*For any* yield forecast, confidence intervals should be provided where the lower bound is less than the mean prediction and the upper bound is greater than the mean prediction.
**Validates: Requirements 5.4**

**Property 22: Price forecast horizons**
*For any* price forecast request, predictions should be provided for all three horizons: 1-month, 3-month, and 6-month.
**Validates: Requirements 6.1**

**Property 23: Price decomposition completeness**
*For any* price forecast, the decomposition into supply-driven and speculation-driven components should be provided, and the sum of components should approximately equal the total price change.
**Validates: Requirements 6.2**

**Property 24: Price forecast input incorporation**
*For any* price forecast, the model should incorporate yield forecasts, historical prices, and market sentiment data as inputs.
**Validates: Requirements 6.3**

**Property 25: Price forecast confidence intervals**
*For any* price forecast, confidence intervals should be provided where the lower bound is less than the mean prediction and the upper bound is greater than the mean prediction.
**Validates: Requirements 6.4**

**Property 26: Causal factor identification**
*For any* price forecast, at least one causal factor should be identified and included in the explanation.
**Validates: Requirements 6.5**

### Optimization Properties

**Property 27: Constraint acceptance**
*For any* optimization request with inventory targets, budget limits, and delivery schedules, all constraint types should be accepted and incorporated into the optimization problem.
**Validates: Requirements 7.1**

**Property 28: Recommendation completeness**
*For any* optimization request with multiple commodities, recommendations should be provided for all requested commodities.
**Validates: Requirements 7.2**

**Property 29: Forecast incorporation in optimization**
*For any* optimization run, both price forecasts and yield forecasts should be used as inputs to the optimization model.
**Validates: Requirements 7.3**

**Property 30: Constraint satisfaction**
*For any* optimization solution, all hard constraints (inventory bounds, budget limits, delivery capacity) should be satisfied within numerical tolerance.
**Validates: Requirements 7.4**

**Property 31: Sensitivity analysis provision**
*For any* optimization result, sensitivity analysis should be provided showing shadow prices for binding constraints.
**Validates: Requirements 7.6**

### Explanation Properties

**Property 32: Explanation generation**
*For any* forecast or recommendation, a natural language explanation should be generated and be non-empty.
**Validates: Requirements 8.1**

**Property 33: Top factors identification**
*For any* forecast, the top influencing factors should be identified, with at most 3 factors listed (or fewer if insufficient factors exist).
**Validates: Requirements 8.2**

**Property 34: Supply shock impact quantification**
*For any* forecast where a supply shock is detected, the expected impact on yield and price should be quantified with numerical values.
**Validates: Requirements 8.3**

**Property 35: Data source citation**
*For any* explanation, specific data sources should be cited (e.g., "NOAA weather data", "Sentinel-2 imagery").
**Validates: Requirements 8.4**

**Property 36: Deviation highlighting**
*For any* recommendation that differs significantly from historical patterns (e.g., >20% deviation), the deviation should be highlighted and explained.
**Validates: Requirements 8.5**

**Property 37: Visualization provision**
*For any* forecast, at least one visualization specification should be provided showing forecast drivers or confidence levels.
**Validates: Requirements 8.6**

### Alert Properties

**Property 38: Alert condition acceptance**
*For any* alert configuration with price thresholds, yield anomalies, or forecast changes, the condition should be accepted and stored.
**Validates: Requirements 9.1**

**Property 39: Alert notification on condition met**
*For any* alert where the condition is met, notifications should be sent via both email and in-app channels.
**Validates: Requirements 9.2**

**Property 40: Alert prioritization by impact**
*For any* set of simultaneously triggered alerts, they should be ordered by estimated financial impact (highest impact first).
**Validates: Requirements 9.4**

**Property 41: Alert management actions**
*For any* active alert, users should be able to successfully snooze or dismiss it, and the alert status should update accordingly.
**Validates: Requirements 9.5**

**Property 42: Alert audit logging**
*For any* triggered alert, an entry should be created in the audit log with timestamp, alert ID, and condition details.
**Validates: Requirements 9.6**

### Dashboard Properties

**Property 43: Dashboard filtering**
*For any* combination of crop type, region, and time horizon filters, the dashboard should display only data matching all selected filters.
**Validates: Requirements 10.2**

**Property 44: Region drill-down**
*For any* region clicked on the map, detailed forecasts and historical trends for that specific region should be displayed.
**Validates: Requirements 10.3**

**Property 45: Heatmap color coding**
*For any* yield anomaly data, the heatmap should use color coding where positive anomalies and negative anomalies are visually distinguishable.
**Validates: Requirements 10.4**

**Property 46: Chart confidence intervals**
*For any* price forecast chart, confidence interval bands should be displayed alongside the mean prediction line.
**Validates: Requirements 10.5**

**Property 47: Export format validity**
*For any* forecast data export, the generated CSV and PDF files should be valid (parseable/openable) and contain the correct forecast data.
**Validates: Requirements 10.6**

### Natural Language Query Properties

**Property 48: Query parsing**
*For any* natural language query, the system should extract intent (forecast, optimization, alert) and entities (commodity, region, time horizon).
**Validates: Requirements 11.1**

**Property 49: Ambiguity handling**
*For any* query that is ambiguous (e.g., missing required entities), the system should ask at least one clarifying question before providing an answer.
**Validates: Requirements 11.3**

**Property 50: Query response format**
*For any* query response, it should include both natural language text and at least one supporting visualization.
**Validates: Requirements 11.5**

### API Properties

**Property 51: API authentication**
*For any* API request with valid credentials (API key or OAuth2 token), the request should be authenticated successfully; for invalid credentials, authentication should fail with HTTP 401.
**Validates: Requirements 12.2**

**Property 52: Rate limiting enforcement**
*For any* user making API requests, the 1001st request within a one-hour window should be rejected with HTTP 429 (Too Many Requests).
**Validates: Requirements 12.3**

**Property 53: Invalid request error handling**
*For any* API request with invalid parameters or malformed body, the response should have HTTP 400 status and include a descriptive error message.
**Validates: Requirements 12.4**

**Property 54: JSON response schema compliance**
*For any* successful API response, the JSON body should validate against the standardized schema for that endpoint.
**Validates: Requirements 12.5**

### Authentication and Authorization Properties

**Property 55: Credential authentication**
*For any* login attempt with valid credentials, authentication should succeed; for invalid credentials, authentication should fail.
**Validates: Requirements 13.1**

**Property 56: Permission verification**
*For any* user action, the system should verify the user's role has the required permission before allowing the action to proceed.
**Validates: Requirements 13.3**

### Monitoring Properties

**Property 57: Metrics emission**
*For any* API request, model inference, or data ingestion operation, corresponding metrics (latency, success rate) should be emitted to the monitoring system.
**Validates: Requirements 14.1**

**Property 58: Error logging completeness**
*For any* error that occurs, a log entry should be created containing the error message, stack trace, and contextual information (user ID, request ID, timestamp).
**Validates: Requirements 14.2**

**Property 59: Health degradation alerting**
*For any* system health metric that falls below threshold (e.g., API success rate < 95%), an alert should be triggered to on-call engineers.
**Validates: Requirements 14.3**

**Property 60: Distributed tracing**
*For any* request that spans multiple components, a trace ID should be propagated through all components and appear in all related logs.
**Validates: Requirements 14.5**

### Scalability Properties

**Property 61: Auto-scaling trigger**
*For any* component experiencing load above the scaling threshold, additional instances should be automatically provisioned.
**Validates: Requirements 15.2**

**Property 62: Fault tolerance**
*For any* single component failure, the system should continue operating with degraded functionality rather than complete failure.
**Validates: Requirements 15.6**

### Security Properties

**Property 63: Data at rest encryption**
*For any* data stored in the Data Lake or database, it should be encrypted using AES-256 encryption.
**Validates: Requirements 16.1**

**Property 64: Data in transit encryption**
*For any* network communication between components, TLS 1.3 should be used for encryption.
**Validates: Requirements 16.2**

**Property 65: Access logging**
*For any* data access operation, an audit log entry should be created with timestamp, user identity, and resource accessed.
**Validates: Requirements 16.3**

**Property 66: Retention policy enforcement**
*For any* data subject to retention policies, it should be automatically deleted when the retention period expires.
**Validates: Requirements 16.4**

**Property 67: Data anonymization**
*For any* data shared with third parties, personally identifiable information should be anonymized or aggregated before sharing.
**Validates: Requirements 16.5**

### Model Management Properties

**Property 68: Model promotion on improvement**
*For any* retrained model that performs better than the current production model (lower error on test set), it should be promoted to production.
**Validates: Requirements 17.3**

**Property 69: Model retention on degradation**
*For any* retrained model that performs worse than the current production model, the current model should be retained and data scientists should be alerted.
**Validates: Requirements 17.4**

**Property 70: Model performance history**
*For any* model version registered in the Model Registry, its performance metrics should be stored and retrievable for historical comparison.
**Validates: Requirements 17.5**

### Sustainability Properties

**Property 71: Carbon footprint estimation**
*For any* procurement recommendation, a carbon footprint estimate should be provided based on transportation distance and commodity type.
**Validates: Requirements 18.1**

**Property 72: Waste reduction tracking**
*For any* procurement decision made using the platform, the estimated food waste reduction should be calculated and tracked.
**Validates: Requirements 18.2**

**Property 73: Sustainability report metrics**
*For any* sustainability report generated, it should include quantified metrics for emissions avoided and waste reduced.
**Validates: Requirements 18.3**

**Property 74: Supplier filtering by certifications**
*For any* supplier filter request with sustainability certifications, only suppliers with matching certifications should be returned.
**Validates: Requirements 18.4**

**Property 75: Sustainability benchmarking**
*For any* sustainability report, performance should be benchmarked against industry averages and the comparison should be included in the report.
**Validates: Requirements 18.6**

## Error Handling

### Error Categories

1. **Data Ingestion Errors**
   - API unavailability: Retry with exponential backoff, alert after 3 failures
   - Schema validation failures: Quarantine invalid data, log details, alert administrators
   - Rate limiting from external APIs: Implement backoff and respect rate limits

2. **Processing Errors**
   - Missing satellite bands: Skip NDVI/EVI computation, log warning, use historical averages
   - Corrupt imagery: Quarantine file, alert data team, exclude from processing
   - Spark job failures: Retry job up to 2 times, alert on repeated failures

3. **ML Pipeline Errors**
   - Feature store unavailable: Use cached features if available, otherwise fail gracefully with error message
   - Model inference timeout: Return cached prediction with staleness indicator
   - Model quality degradation: Alert data scientists, continue using current model

4. **Optimization Errors**
   - Infeasible problem: Relax constraints iteratively, inform user which constraints conflict
   - Solver timeout: Return best solution found so far with optimality gap indicator
   - Numerical instability: Scale problem, retry with different solver settings

5. **API Errors**
   - Invalid request parameters: Return HTTP 400 with detailed validation errors
   - Authentication failures: Return HTTP 401 with clear error message
   - Rate limit exceeded: Return HTTP 429 with Retry-After header
   - Internal server errors: Return HTTP 500, log full context, alert on-call

6. **Dashboard Errors**
   - API request failures: Display cached data with staleness warning
   - Rendering errors: Show error boundary with option to reload
   - Export failures: Provide error message and suggest retry

### Error Recovery Strategies

**Graceful Degradation**:
- If real-time forecasts unavailable, serve cached forecasts with staleness indicator
- If optimization engine unavailable, provide rule-based recommendations
- If explanations fail to generate, provide forecast without explanation

**Circuit Breaker Pattern**:
- Implement circuit breakers for external API calls
- Open circuit after 5 consecutive failures
- Half-open after 60 seconds to test recovery
- Close circuit after 3 consecutive successes

**Retry Logic**:
- Idempotent operations: Retry up to 3 times with exponential backoff
- Non-idempotent operations: Use idempotency keys to prevent duplicates
- Transient errors: Retry immediately once, then with backoff
- Permanent errors: Fail fast without retries

**Data Quality Checks**:
- Validate data ranges (e.g., NDVI between -1 and 1)
- Check for temporal consistency (no future dates)
- Verify spatial consistency (coordinates within valid bounds)
- Flag anomalies for manual review

## Testing Strategy

### Dual Testing Approach

The platform requires both unit testing and property-based testing for comprehensive coverage:

- **Unit tests**: Verify specific examples, edge cases, and error conditions
- **Property tests**: Verify universal properties across all inputs
- Both approaches are complementary and necessary

### Unit Testing

**Focus Areas**:
- Specific examples demonstrating correct behavior
- Edge cases (empty inputs, boundary values, null handling)
- Error conditions and exception handling
- Integration points between components
- Mock external dependencies (APIs, databases)

**Example Unit Tests**:
```python
def test_ndvi_computation_example():
    """Test NDVI computation with known values"""
    red = np.array([100, 150, 200])
    nir = np.array([200, 250, 300])
    expected = np.array([0.333, 0.25, 0.2])
    result = compute_ndvi(red, nir)
    np.testing.assert_array_almost_equal(result, expected, decimal=3)

def test_validation_rejects_invalid_schema():
    """Test that invalid data is rejected"""
    invalid_data = {"temperature": "not a number"}
    result = validator.validate(invalid_data, weather_schema)
    assert not result.is_valid
    assert "temperature" in result.errors

def test_optimization_with_infeasible_constraints():
    """Test handling of infeasible optimization problem"""
    constraints = ProcurementConstraints(
        min_inventory={"corn": 1000},
        max_inventory={"corn": 500},  # Infeasible: min > max
        budget_per_period={0: 10000}
    )
    result = optimizer.solve(constraints)
    assert result.status == "infeasible"
    assert "conflicting constraints" in result.message.lower()
```

### Property-Based Testing

**Configuration**:
- Use Hypothesis (Python), fast-check (TypeScript), or QuickCheck (Haskell)
- Minimum 100 iterations per property test
- Each test tagged with feature name and property number
- Tag format: `# Feature: agricultural-commodity-forecasting, Property N: [property text]`

**Property Test Examples**:

```python
from hypothesis import given, strategies as st
import hypothesis.extra.numpy as npst

@given(
    red=npst.arrays(dtype=np.float32, shape=st.integers(1, 1000), 
                    elements=st.floats(0, 255)),
    nir=npst.arrays(dtype=np.float32, shape=st.integers(1, 1000),
                    elements=st.floats(0, 255))
)
def test_ndvi_range_property(red, nir):
    """
    Feature: agricultural-commodity-forecasting, Property 10: NDVI computation correctness
    For any satellite imagery, NDVI should be in range [-1, 1]
    """
    # Ensure same shape
    assume(red.shape == nir.shape)
    # Avoid division by zero
    assume(not np.any((red + nir) == 0))
    
    ndvi = compute_ndvi(red, nir)
    
    # Property: NDVI must be in valid range
    assert np.all(ndvi >= -1.0)
    assert np.all(ndvi <= 1.0)

@given(
    data=st.data(),
    num_commodities=st.integers(1, 10),
    num_periods=st.integers(1, 12)
)
def test_optimization_constraint_satisfaction(data, num_commodities, num_periods):
    """
    Feature: agricultural-commodity-forecasting, Property 30: Constraint satisfaction
    For any optimization solution, all constraints should be satisfied
    """
    # Generate random but feasible constraints
    commodities = [f"commodity_{i}" for i in range(num_commodities)]
    constraints = generate_feasible_constraints(data, commodities, num_periods)
    forecasts = generate_price_forecasts(data, commodities, num_periods)
    
    result = optimizer.solve(forecasts, constraints)
    
    # Property: Solution must satisfy all constraints
    if result.status == "optimal":
        assert verify_inventory_constraints(result.purchase_plan, constraints)
        assert verify_budget_constraints(result.purchase_plan, forecasts, constraints)
        assert verify_delivery_constraints(result.purchase_plan, constraints)

@given(
    forecast_data=st.builds(YieldForecast, 
                           commodity=st.sampled_from(["corn", "wheat", "soybeans"]),
                           region=st.text(min_size=1, max_size=50),
                           predictions=st.lists(st.floats(0, 100), min_size=1))
)
def test_confidence_intervals_validity(forecast_data):
    """
    Feature: agricultural-commodity-forecasting, Property 21: Yield forecast confidence intervals
    For any yield forecast, lower bound < mean < upper bound
    """
    forecast = generate_forecast_with_confidence(forecast_data)
    
    # Property: Confidence intervals must be valid
    for prediction in forecast.predictions:
        assert prediction.confidence_lower < prediction.yield_tons_per_hectare
        assert prediction.yield_tons_per_hectare < prediction.confidence_upper

@given(
    alert_configs=st.lists(
        st.builds(AlertConfig,
                 commodity=st.sampled_from(["corn", "wheat"]),
                 condition=st.builds(PriceThreshold, 
                                    threshold=st.floats(10, 1000)),
                 estimated_impact=st.floats(1000, 1000000)),
        min_size=2,
        max_size=10
    )
)
def test_alert_prioritization(alert_configs):
    """
    Feature: agricultural-commodity-forecasting, Property 40: Alert prioritization by impact
    For any set of triggered alerts, they should be ordered by financial impact
    """
    # Trigger all alerts
    triggered_alerts = [trigger_alert(config) for config in alert_configs]
    
    # Get prioritized list
    prioritized = alert_manager.prioritize_alerts(triggered_alerts)
    
    # Property: Alerts should be in descending order of impact
    impacts = [alert.estimated_impact for alert in prioritized]
    assert impacts == sorted(impacts, reverse=True)
```

### Integration Testing

**Scope**:
- End-to-end workflows (ingestion → processing → ML → API → dashboard)
- Component interactions (API ↔ ML Pipeline, Optimization ↔ Forecasting)
- External system integrations (Auth0, external APIs)

**Test Environments**:
- Staging environment with production-like infrastructure
- Synthetic data for reproducible tests
- Mock external APIs for controlled testing

### Performance Testing

**Load Testing**:
- Simulate 10,000 concurrent users
- Measure API latency at various percentiles (p50, p95, p99)
- Verify auto-scaling triggers correctly

**Throughput Testing**:
- Process 1TB of satellite imagery
- Measure end-to-end latency from ingestion to forecast availability
- Identify bottlenecks

**Stress Testing**:
- Push system beyond normal capacity
- Verify graceful degradation
- Test recovery after overload

### Security Testing

**Penetration Testing**:
- SQL injection attempts
- XSS attacks on dashboard
- Authentication bypass attempts
- Rate limit evasion

**Compliance Testing**:
- GDPR data deletion requests
- CCPA data access requests
- Encryption verification (at rest and in transit)

### Deployment Strategy

**Continuous Integration**:
- Run unit tests and property tests on every commit
- Fail build if any test fails or coverage drops below 80%
- Run linting and type checking

**Continuous Deployment**:
- Deploy to staging automatically on main branch
- Run integration tests in staging
- Require manual approval for production deployment
- Use blue-green deployment for zero-downtime updates

**Monitoring and Rollback**:
- Monitor error rates and latency after deployment
- Automatic rollback if error rate exceeds 1% or p99 latency exceeds 2x baseline
- Canary deployments for high-risk changes (10% traffic for 1 hour before full rollout)

### Test Data Management

**Synthetic Data Generation**:
- Generate realistic satellite imagery with known properties
- Create synthetic weather data with controlled patterns
- Generate price data with known trends and volatility

**Data Versioning**:
- Version test datasets for reproducibility
- Store test data in S3 with immutable versions
- Document data generation procedures

**Privacy**:
- Never use production data in tests without anonymization
- Generate synthetic user data for testing
- Scrub logs of any PII before analysis
