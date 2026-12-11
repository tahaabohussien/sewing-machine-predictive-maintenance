FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir "streamlit==1.68.*" "plotly==6.*" "pymongo==4.*" "pandas==2.*"
COPY . .
EXPOSE 8501
CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0"]
