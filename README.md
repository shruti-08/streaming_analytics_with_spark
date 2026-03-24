# 🚖 Ride Sharing Analytics using Spark Structured Streaming

## 📌 Overview
This project implements a real-time analytics pipeline for a ride-sharing platform using Apache Spark Structured Streaming. It processes continuously generated ride data, performs aggregations, and analyzes trends over time.

---

## 🎯 Objectives
- Ingest real-time streaming data  
- Perform driver-level aggregations  
- Analyze time-based trends using window functions  

---

## 🗂️ Project Structure
```
ride-sharing-analytics/
├── outputs/
│   ├── task_1/
│   ├── task_2/
│   └── task_3/
├── task1.py
├── task2.py
├── task3.py
├── data_generator.py
└── README.md
```

---

## ⚙️ Tech Stack
- Python 3  
- PySpark (Spark Structured Streaming)  
- Faker  

---

## 📥 Data Pipeline
- `data_generator.py` simulates real-time ride data  
- Data is streamed via socket (`localhost:9999`)  
- Spark processes the stream and performs transformations  
- Results are written to console and CSV outputs  

---

## 🚀 How to Run

### Step 1: Install Dependencies
```
pip install pyspark faker
```

### Step 2: Start Data Generator
```
python data_generator.py
```

### Step 3: Run Tasks (in separate terminals)
```
python task1.py
python task2.py
python task3.py
```

---

## 📊 Tasks Description

### ✅ Task 1: Streaming Ingestion
- Reads data from socket stream  
- Parses JSON into structured columns  
- Outputs data to console  

---

### ✅ Task 2: Driver-Level Aggregations
- Computes:
  - Total fare per driver  
  - Average trip distance per driver  
- Outputs results to CSV  

---

### ✅ Task 3: Time-Based Window Analysis
- Converts timestamp to proper format  
- Applies:
  - 5-minute window  
  - 1-minute sliding interval  
  - Watermarking  
- Outputs aggregated trends to CSV  

---

## 📁 Outputs
```
outputs/task_1/
outputs/task_2/
outputs/task_3/
```

---

## 🔍 Key Features
- Real-time data processing using Spark Streaming  
- Window-based analytics with watermarking  
- Scalable and modular pipeline design  
- Automated data generation for testing  

---

## 📌 Learnings
- Hands-on experience with streaming data pipelines  
- Understanding of event-time processing and windowing  
- Building end-to-end data workflows using Spark  

---

## ✅ Submission Checklist
- [x] Python scripts implemented  
- [x] Output files generated  
- [x] README completed  
- [x] Project pushed to GitHub  