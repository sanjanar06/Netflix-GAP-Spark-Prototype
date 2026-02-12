# How to Run the Spark Architecture Deep Dive Notebook

## ⚠️ Important: PySpark is Not Installed Locally

The notebook you're trying to run needs **PySpark**, which is installed in the **Docker container**, not on your local machine.

## You Have Two Options:

---

### Option 1: Run Jupyter Inside Docker (Recommended)

The Docker setup already includes a Jupyter server that has PySpark installed!

**Steps:**

1. **Make sure Docker containers are running:**
   ```bash
   docker-compose ps
   ```

2. **Access Jupyter from the Docker container:**
   ```bash
   # The Jupyter service should already be running at:
   http://localhost:8888
   ```

3. **Get the Jupyter token:**
   ```bash
   docker logs jupyter-spark 2>&1 | grep token
   ```
   
   OR check the docker-compose.yml for the configured token.

4. **Open the notebook in Docker Jupyter:**
   - Go to `http://localhost:8888`
   - Enter the token
   - Navigate to `notebooks/spark_architecture_deep_dive.ipynb`
   - Now PySpark will work!

---

### Option 2: Install PySpark Locally (Not Recommended)

If you want to run the notebook on your local Jupyter:

```bash
# In your local environment
pip install pyspark

# Note: This won't connect to your Spark cluster
# You'll run in local mode instead
```

**Limitation:** You won't be able to connect to the Spark cluster at `spark://spark-master:7077` from local Jupyter.

---

## Recommended Approach

**Use Docker Jupyter (Option 1)** because:
- ✅ PySpark already installed
- ✅ Connected to Spark cluster
- ✅ Can see Spark UI at `http://localhost:8080`
- ✅ Access to `/opt/spark-output/` data

---

## Quick Fix Summary

I've fixed the notebook formatting issues:
- ✅ Fixed escaped newlines
- ✅ Fixed escaped quotes  
- ✅ Fixed double backslashes

**Reload your Jupyter page (Cmd+R) to see the fixes.**

But to actually **run** the cells with PySpark, use the Docker Jupyter server!
