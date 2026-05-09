from datetime import datetime, timedelta
from massive import restclient
import pandas as pd
import requests
from airflow.sdk import task, dag
from sqlalchemy import create_engine
import os

load_dotenv()


@dag(
    dag_id='stock_etl_dag',
    schedule = '@daily',
    start_date = datetime(2026, 4, 20),
    catchup = False
)

def stock_etl_dag():
    
    @task
    def extract_stock_data():
        ticker = 'AAPL' #i chose the apple stock as my ticker
        start_date = '2026-04-20'
        end_date = '2026-04-23' 
        url = f"https://api.massive.com/v2/aggs/ticker/{ticker}/range/1/hour/{start_date}/{end_date}?apiKey=dsW5yMuIyUtvdcZx3RkMpEvXMVCCZ16X" #url for the api call
        response = requests.get(url) #requesting the data from the api, 
        response.raise_for_status() #i check if the request was successful to ensure that we don't get any errors later on when we try to work with the data
        data = response.json() #i convert the data to json format because it is easier to work with in python and it is the format that the api returns the data in
        results = data.get('results', []) #i get the 'results' key from the data, which contains the stock data, and if it doesn't exist, it return an empty list to avoid errors
        return results #i return the data so that it can be used in the next step of the etl process
        
   
    @task
    def transform_stock_data(results):
        df = pd.DataFrame(results) #i convert the data to a dataframe format because it is easier to manipulate and analyze
        df = df.rename(columns={
            'o': 'open',
            'c': 'close',
            'h': 'high',
            'l': 'low',
            'v': 'volume',
            't': 'timestamp'

        })

        df['timestamp'] = pd.to_datetime(df['timestamp'], unit='ms') #i convert the timestamp from milliseconds to a datetime format that is easier to work with
        df['price_change'] = df['close'] - df['open'] #i calculate the price change by subtracting the open price from the close price, this will give us an idea of how much the stock price changed during the day
        df['avg_price'] = (df['high'] + df['low']) / 2 #i calculate the average price by taking the average of the high and low prices, this will give us an idea of the average price of the stock during the day
        df = df.drop(columns=['n', 'vw'], errors='ignore') #i drop the columns that i don't need for my analysis, this will make it easier to work with the data and reduce the amount of memory used
        df = df[['timestamp', 'open', 'high', 'low', 'close', 'volume', 'price_change', 'avg_price']] #i reorder the columns to make it easier to read and analyze
        print(df.head())
        return df #i return the transformed data so that it can be used in the next step of the etl process
    
    
    @task
    def load_stock_data(df):
        DB_NAME = os.getenv("DB_NAME") #i get the database name from the environment variable, this is a good practice to keep sensitive information like database credentials out of the code
        DB_USER = os.getenv("DB_USER") #i get the database user from the environment variable, this is a good practice to keep sensitive information like database credentials out of the code
        DB_PASSWORD = os.getenv("DB_PASSWORD") #i get the database password from the environment variable, this is a good practice to keep sensitive information like database credentials out of the code
        DB_HOST = os.getenv("DB_HOST") #i get the database host from the environment variableisgood practice to keep sensitive information like database credentials out of the code
        DB_PORT = os.getenv("DB_PORT") #i get the database port from the environment variable
        
        engine = create_engine(f'postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}')
        df.to_sql(
    name="stock_prices",
    con=engine,
    if_exists="replace",   
    index=False
) #i load the data into a postgresql database using sqlalchemy, i replace the existing data in the table if it already exists, and i don't include the index in the database because it is not necessary for this analysis
    
    



