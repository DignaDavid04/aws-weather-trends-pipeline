# AWS Weather Trends Pipeline

An end-to-end cloud-based data engineering pipeline that processes historical weather data using **Apache Spark (PySpark)** on **AWS EMR**, stores results in **Amazon S3**, generates trend visualizations, and forecasts future weather conditions using a custom-built linear regression model.

![Architecture Diagram](architecture/architecture-diagram.pdf)

---


## Project Overview

Analyzing historical weather data is crucial for understanding climate patterns and making informed decisions. This project addresses the challenge of processing large volumes of time-series weather data in a scalable and reproducible manner.

**The pipeline performs the following steps:**

1. Ingests raw weather CSV data from an Amazon S3 bucket
2. Processes and aggregates the data into weekly and monthly trends using PySpark on an EMR cluster
3. Forecasts future weather conditions using a from-scratch linear regression model
4. Generates trend visualizations and saves plots back to S3
5. Maintains version control via GitHub with SSH integration from the EMR master node

---

## Architecture

```text
Open-Meteo API ──▶ Amazon S3 (data/) ──▶ Amazon EMR Cluster ──▶ Amazon S3 (output/)
                                              │                        │
                                         PySpark Job              ├── weekly_trends/
                                         (Spark Submit)           ├── monthly_trends/
                                              │                   └── plot_trends/
                                         EMR Master Node
                                              │
                                         SSH + Git Push
                                              │
                                              ▼
                                           GitHub
```

---

## AWS Services Used

| Service | Purpose |
|:--------|:--------|
| **Amazon S3** | Object storage for raw data, scripts, processed outputs, and visualization plots |
| **Amazon EMR** | Managed cluster platform (emr-7.9.0) for distributed Spark job execution |
| **Amazon EC2** | Underlying compute instances (m4.large) powering the EMR cluster nodes |
| **AWS IAM** | Role-based access control with EMR_DefaultRole, EMR_EC2_DefaultRole, and LabRole |

---

## Tools and Technologies

| Category | Tools |
|:---------|:------|
| **Cloud Platform** | AWS (EMR, S3, EC2, IAM) |
| **Big Data Framework** | Apache Spark 3.5.5 (PySpark), Hadoop 3.4.1 |
| **Programming Language** | Python 3 |
| **Data Visualization** | Matplotlib |
| **AWS SDK** | Boto3 |
| **Version Control** | Git, GitHub |
| **SSH Client** | PuTTY |
| **EMR Release** | emr-7.9.0 |

---

## Dataset

| Property | Details |
|:---------|:--------|
| **Source** | [Open-Meteo Historical Weather API](https://open-meteo.com/) |
| **Location** | Gdańsk, Poland (54.36°N, 18.62°E, 25m elevation) |
| **Format** | CSV |
| **Time Period** | March 2025 - June 2025 |

### Variables Used

| Column Name | Description |
|:------------|:------------|
| `time` | Date of observation |
| `temperature_2m_max` | Daily maximum temperature (°C) |
| `temperature_2m_min` | Daily minimum temperature (°C) |
| `temperature_2m_mean` | Daily mean temperature (°C) |
| `wind_speed_10m_mean` | Daily mean wind speed (km/h) |
| `precipitation_sum` | Daily total precipitation (mm) |

---

## Pipeline Workflow

**Step 1 — Data Ingestion**

Raw weather CSV file is uploaded to the S3 bucket at `s3://myweatherbucket-1/data/`.

**Step 2 — Data Processing with PySpark on EMR**

- Reads CSV from S3 using SparkSession with S3A connector
- Casts columns to proper data types (`DoubleType`, `TimestampType`)
- Drops rows with null values
- Adds derived columns: `date`, `week` (week of year), and `month`

**Step 3 — Trend Aggregation**

Groups processed data by `week` and `month` to compute the following aggregates:

| Metric | Description |
|:-------|:------------|
| `min_temp` | Minimum temperature |
| `max_temp` | Maximum temperature |
| `avg_temp` | Average temperature |
| `avg_wind` | Average wind speed |
| `total_precip` | Total precipitation |

**Step 4 — Forecasting with Custom Linear Regression**

- Implements a least-squares linear regression model from scratch without external ML libraries
- Uses the week number as the independent variable to predict temperature, wind speed, and precipitation
- Generates a 4-week ahead forecast
- Applies a `max(0, prediction)` constraint on precipitation to prevent physically impossible negative values

**Step 5 — Visualization and Storage**

- Generates multi-panel weekly trend and forecast plots using Matplotlib
- Generates monthly trend plots for temperature, wind speed, and precipitation
- Saves all plots as PNG images to `s3://myweatherbucket-1/output/plot_trends/`
- Saves aggregated CSV results to the corresponding S3 output directories

---

## Key Features

- **Distributed Processing** — PySpark running on a multi-node EMR cluster for scalable data processing
- **Custom ML Model** — Linear regression built from scratch using only standard Python math operations
- **Non-Negative Forecasting** — Physical constraint ensures precipitation forecasts are never negative
- **End-to-End Cloud Pipeline** — Data flows entirely through AWS services (S3 → EMR → S3)
- **Automated Visualization** — Plots are generated and uploaded to S3 programmatically via Boto3
- **GitHub-EMR Integration** — SSH key-based authentication from the EMR master node to GitHub for version control

---

## AWS Infrastructure Setup

### S3 Bucket Structure

```text
myweatherbucket-1/
├── data/                  # Raw weather CSV file
├── src/                   # PySpark processing script
└── output/
    ├── weekly_trends/     # Spark CSV output (weekly aggregates)
    ├── monthly_trends/    # Spark CSV output (monthly aggregates)
    └── plot_trends/       # Matplotlib PNG visualization plots
```

### EMR Cluster Configuration

| Parameter | Value |
|:----------|:------|
| **Cluster Name** | My Weather Cluster |
| **EMR Release** | emr-7.9.0 |
| **Applications** | Spark 3.5.5, Hadoop 3.4.1, Hive 3.1.3, Hue 4.11.0, Livy 0.8.0, Jupyter Enterprise Gateway 2.6.0 |
| **Instance Type** | m4.large |
| **Node Configuration** | 1 Primary + 1 Core + 1 Task |
| **Service Role** | EMR_DefaultRole |
| **EC2 Instance Profile** | EMR_EC2_DefaultRole |
| **Auto-Scaling Role** | LabRole |
| **EC2 Key Pair** | Newpairkey |

### Spark Submit Command

```bash
spark-submit --deploy-mode cluster --master yarn \
  --executor-memory 4g --num-executors 2 \
  s3://myweatherbucket-1/src/weather_pyspark.py
```

---

## Results and Output

### Weekly Trends Sample

| Week | Min Temp (°C) | Max Temp (°C) | Avg Temp (°C) | Avg Wind (km/h) | Total Precip (mm) |
|:-----|:--------------|:--------------|:--------------|:-----------------|:-------------------|
| 11   | -0.6          | 7.4           | 2.10          | 13.10            | 7.6                |
| 12   | -2.0          | 13.7          | 5.03          | 18.73            | 1.8                |
| 13   | 1.1           | 16.1          | 7.76          | 9.19             | 0.8                |
| 14   | 0.9           | 16.1          | 5.63          | 12.41            | 0.6                |
| 15   | 0.4           | 19.7          | 6.91          | 10.50            | 1.5                |

### Monthly Trends Sample

| Month | Min Temp (°C) | Max Temp (°C) | Avg Temp (°C) | Avg Wind (km/h) | Total Precip (mm) |
|:------|:--------------|:--------------|:--------------|:-----------------|:-------------------|
| 3     | -2.0          | 16.1          | 5.85          | 13.57            | 4.2                |
| 4     | 0.4           | 26.5          | 9.46          | 9.85             | 21.4               |
| 5     | 2.1           | 22.9          | 11.01         | 9.99             | 40.9               |
| 6     | 9.1           | 28.9          | 17.02         | 11.32            | 23.0               |

### 4-Week Weather Forecast

Generated using the custom-built linear regression model:

```text
Week   | Avg Temp (°C)   | Avg Wind (km/h)    | Total Precip (mm)
-----------------------------------------------------------------
26     | 17.71           | 9.79               | 9.71
27     | 18.61           | 9.64               | 10.18
28     | 19.52           | 9.48               | 10.65
29     | 20.42           | 9.33               | 11.12
```

### Weekly Trends and Forecast Plot

![Weekly Trends](output/plot_trends/weekly_trends_and_forecasts_plot.png)

### Monthly Trends Plot

![Monthly Trends](output/plot_trends/monthly_trends_plot.png)

---

## Project Structure

```text
aws-weather-trends-pipeline/
│
├── data/
│   └── Weather_Report_open-meteo-54.36N18.62E25m.csv    # Raw weather dataset
│
├── src/
│   └── weather_pyspark.py                               # Main PySpark processing script
│
├── docs/
│   └── Local_Weather_Trends_Dashboard_Report.pdf        # Full project documentation
│
├── output/
│   ├── weekly_trends/                                   # Weekly aggregated CSV output
│   │   └── part-00000-feaa394d-e8cb-496b-9543-61828f597955-c000.csv
│   │
│   ├── monthly_trends/                                  # Monthly aggregated CSV output
│   │   └── part-00000-244506c5-4562-4801-b5a8-f4249460e42d-c000.csv
│   └── plot_trends/                                     # Generated visualization plots
│       ├── weekly_trends_and_forecasts_plot.png
│       └── monthly_trends_plot.png
│
├── architecture/
│   └── architecture-diagram.png                         # Pipeline architecture diagram
│
├── LICENSE
└── README.md
```

---

## How to Reproduce

### Prerequisites

- AWS Account with access to EMR, S3, and EC2 services
- PuTTY (Windows) or a terminal SSH client (macOS/Linux)
- Python 3.x with PySpark, Boto3, and Matplotlib installed

### Step 1 — Create S3 Bucket and Upload Files

```bash
aws s3 mb s3://your-weather-bucket

aws s3 cp data/Weather_Report_open-meteo-54.36N18.62E25m.csv \
  s3://your-weather-bucket/data/

aws s3 cp src/weather_pyspark.py \
  s3://your-weather-bucket/src/
```

### Step 2 — Update S3 Paths in the Script

Open `src/weather_pyspark.py` and update the bucket name:

```python
INPUT_PATH = "s3://your-weather-bucket/data/Weather_Report_open-meteo-54.36N18.62E25m.csv"
OUTPUT_WEEKLY_CSV = "s3://your-weather-bucket/output/weekly_trends"
OUTPUT_MONTHLY_CSV = "s3://your-weather-bucket/output/monthly_trends"
OUTPUT_PLOTS = "s3://your-weather-bucket/output/plot_trends"
```

### Step 3 — Launch EMR Cluster

Configure the cluster with the following settings:

- **Release:** emr-7.9.0
- **Applications:** Spark, Hadoop, Hive
- **Instance Type:** m4.large
- **Nodes:** 1 Primary + 1 Core + 1 Task
- **IAM Roles:** EMR_DefaultRole and EMR_EC2_DefaultRole

### Step 4 — Submit the Spark Job

```bash
spark-submit --deploy-mode cluster --master yarn \
  --executor-memory 4g --num-executors 2 \
  s3://your-weather-bucket/src/weather_pyspark.py
```

### Step 5 — View Results

Navigate to `s3://your-weather-bucket/output/` in the AWS console to view:

- Aggregated CSV files in `weekly_trends/` and `monthly_trends/`
- Visualization plots in `plot_trends/`
- Use S3 Select to query CSV files directly from the console

---

## License
This project is licensed under the MIT License. See the `LICENSE` file for details.

## Author & Academic Context
This project was developed as an educational initiative at the **Gdańsk University of Technology**, Faculty of Electronics, Telecommunications and Informatics.

* **Author:** Digna David
* **Course:** Intelligent Management Systems (IMS)
* **Supervisor:** Jakub Wszołek
* **Date:** June 2025
---

## Acknowledgements

- [Open-Meteo](https://open-meteo.com/) — Free historical weather data API
- [AWS Academy](https://aws.amazon.com/training/awsacademy/) — Cloud lab environment for hands-on learning
- [Apache Spark](https://spark.apache.org/) — Distributed data processing engine