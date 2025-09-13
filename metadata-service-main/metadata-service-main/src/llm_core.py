
from dotenv import load_dotenv
from vanna.openai import OpenAI_Chat
from vanna.chromadb import ChromaDB_VectorStore
import os
import pandas as pd
import clickhouse_connect
from sqlalchemy import create_engine
import urllib.parse 


load_dotenv()

class MyVanna(ChromaDB_VectorStore, OpenAI_Chat):
    def __init__(self, config=None):
        ChromaDB_VectorStore.__init__(self, config=config)
        OpenAI_Chat.__init__(self, config=config)

vn = MyVanna(config={'api_key': os.getenv("OPENAI_API_KEY"), 'model': 'gpt-4.1',"base_url": os.getenv("OPENAI_BASE_URL")})


# There's usually a library for connecting to your type of database. Any SQL database will work here -- you just have to use the right library.
# conn_details = {...}  # fill this with your connection details
CLICKHOUSE_CONFIG = {
    'host': os.getenv('CLICKHOUSE_HOST', 'localhost'),
    'port': os.getenv('CLICKHOUSE_PORT', '18123'),
    'user': os.getenv('CLICKHOUSE_USER', 'default'),
    'password': urllib.parse.quote_plus(os.getenv('CLICKHOUSE_PASSWORD', '')),
    "database": os.getenv('CLICKHOUSE_DATABASE', ''),
}
connection_string = f'clickhousedb://{CLICKHOUSE_CONFIG["user"]}:{CLICKHOUSE_CONFIG["password"]}@{CLICKHOUSE_CONFIG["host"]}:{CLICKHOUSE_CONFIG["port"]}/{CLICKHOUSE_CONFIG["database"]}'
engine = create_engine(connection_string)

# You define a function that takes in a SQL query as a string and returns a pandas dataframe
def run_sql(sql: str) -> pd.DataFrame:
    df = pd.read_sql_query(sql, engine)
    return df

# This gives the package a function that it can use to run the SQL
vn.run_sql = run_sql
vn.run_sql_is_set = True