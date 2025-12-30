# Large-Scale Data Analytics and Machine Learning with Apache Spark

## Overview
This project implements scalable big data analytics and machine learning workflows using Apache Spark. It combines low-level distributed processing with Spark RDDs, declarative analytics using SparkSQL, and predictive modeling using Spark MLlib to solve real-world data-intensive problems. The project emphasizes parallelism, scalability, and efficient computation on large datasets.

---

## Problem Statement
This project is divided into two major components, each focusing on a different aspect of large-scale data processing and analytics using Spark.

**1. Scalable Virtual Handshake Analytics (Spark RDDs)**

In this scenario, individuals attending an event are represented as points in a two-dimensional space. Every individual has a virtual handshake application installed, but only a subset of users initially has the application activated. When two individuals come within a fixed distance threshold (e.g., 6 units), and at least one user has the application activated, the inactive user becomes activated automatically.

Using large spatial datasets, the objective is to design scalable Spark RDD-based solutions to:
1. Identify individuals within a specified distance of activated users
2. Simulate proximity-based activation events
3. Compute activation relationships and proximity counts efficiently

These tasks are implemented using distributed Spark primitives such as RDD transformations, broadcast variables, and parallel joins, without relying on SparkSQL.


**2. Purchase Transaction Analytics and Prediction (SparkSQL & MLlib)**

The second part of the project focuses on analyzing large-scale customer and purchase transaction datasets. Using SparkSQL, the system performs filtering, grouping, aggregation, and joins to extract insights about purchasing behavior.

Building on this analysis, Spark MLlib is used to train and evaluate multiple regression models to predict total purchase amounts. The models are trained and tested on large datasets and evaluated using standard regression metrics to compare performance and accuracy.

Together, these components demonstrate how Apache Spark can be used to integrate distributed processing, SQL-based analytics, and machine learning pipelines to solve complex big data problems at scale.

---

## Objectives
- Process and analyze large datasets using Apache Spark
- Perform distributed queries using RDDs, broadcast variables, and SparkSQL
- Build and evaluate machine learning models at scale using Spark MLlib
- Demonstrate efficient big-data patterns such as distributed joins, aggregation, and encoding

---

## Datasets Used

### 1. Ecommerce Customer Dataset from Kaggle (https://www.kaggle.com/datasets/shriyashjagtap/e-commerce-customer-for-behavior-analysis?select=ecommerce_customer_data_large.csv)
Used for regression modeling to predict **Total Purchase Amount**.

**Features include:**
- Product Price
- Quantity
- Customer Age
- Returns
- Churn
- Gender (categorical)
- Product Category (categorical)
- Payment Method (categorical)

This dataset is used to demonstrate:
- Data cleaning and type casting
- Feature engineering
- One-hot encoding for categorical variables
- Model training and evaluation at scale

---

### 2. Spatial Activation Datasets
Used for proximity-based analytics using Spark RDDs. Three datasets will be used

- **PEOPLE** should be a large dataset representing everyone present at the event. While all individuals have the HANDSHAKE app installed, not everyone has it actively running at the start. The dataset includes information about each person, such as their location (x, y), a 
unique identifier, and other attributes. The dataset does not specify which individuals have their app active initially.
- **ACTIVATED** should be a smaller dataset that consists of people with the HANDSHAKE app initially active. It is a subset of the PEOPLE dataset and follows the same structure, containing the same fields for location, identifier, and attributes. These individuals are capable of activating the HANDSHAKE app for nearby users within a specified range.
- **PEOPLE_WITH_HANDSHAKE_INFO** should be a dataset including the same information as PEOPLE but has an additional "HANDSHAKE" column indicating whether the app is currently active for each person ("yes" or "no"). At the start, the "HANDSHAKE" 
values are determined based on the ACTIVATED dataset, with "yes" for individuals in ACTIVATED and "no" for all others.

These datasets enable:
- Distance-based joins
- Broadcast-based optimization
- Proximity detection and aggregation logic

---

### 3. Transactional Datasets
Used for SparkSQL analytics. Two datasets will be used

- **PURCHASES** – This dataset should have the following attributes for each purchase transaction: 
1) TransID: unique sequential number (integer) from 1 to 5,000,000 (5M purchases)
2) CustID: References one of the customer IDs, i.e., on Avg. a customer has 100 transactions.
3) TransTotal: Purchase amount as random number (float) between 10 and 2000
4) TransNumItems: Number of items as random number (integer) between 1 and 15
5) TransDesc: Text of characters of length between 20 and 50 (careful: no commas)

- **CUSTOMERS** – This dataset should have the following attributes for each customer: 
1) ID: unique sequential number (integer) from 1 to 50,000 (50,000 lines)
2) Name: random sequence of characters of length between 10 and 20 (careful: no commas)
3) Age: random number (integer) between 18 to 100
4) CountryCode: random number (integer) between 1 and 500
5) Salary: random number (float) between 100 and 10,000,000 

Used to demonstrate:
- SQL-based filtering
- Grouping and aggregation
- Joins across datasets
- Writing distributed results to output files

---

## Project Components

### 1. Machine Learning with Spark MLlib
Implemented regression models to predict purchase behavior:
- Linear Regression
- Decision Tree Regression
- Random Forest Regression

Key steps:
- Feature vector assembly using `VectorAssembler`
- One-hot encoding of categorical variables
- Train/test split (80/20)
- Model evaluation using RMSE, MSE, and R²

---

### 2. Distributed Analytics with RDDs
Implemented spatial queries using Spark RDDs:
- Identifying individuals within a fixed distance of activated users
- Broadcasting reference datasets for efficient joins
- Counting and grouping proximity-based relationships

This highlights low-level Spark execution and optimization concepts.

---

### 3. SparkSQL Analytics
Implemented SQL-based analytics using SparkSQL:
- Filtering transactions based on thresholds
- Grouping and aggregating transactional data
- Computing min, max, median values
- Joining customer and purchase data for demographic insights

Results are written to single CSV outputs for downstream analysis.

---

## Tech Stack
- **Apache Spark**
  - Spark Core (RDDs)
  - SparkSQL
  - Spark MLlib
- **Scala**
- **Distributed Computing Concepts**
  - Broadcast variables
  - Distributed joins
  - Aggregations
- **Machine Learning**
  - Regression modeling
  - Feature engineering
  - Model evaluation metrics

---

## What This Project Demonstrates
- End-to-end big data processing using Spark
- Practical machine learning applied at scale
- Efficient use of clustered computing techniques
- Ability to combine SQL, ML, and low-level distributed logic in one system
- Strong foundation in data engineering and applied data science workflows

---

## How to Run
1. Ensure Apache Spark is installed locally
2. Update file paths to point to dataset locations
3. Run individual Scala objects using `spark-submit` or IntelliJ IDEA
4. Outputs will be written to the specified output directories

---
