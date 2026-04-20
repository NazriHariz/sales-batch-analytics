from sqlalchemy import create_engine
from etl import transformation

DATABASE_NAME = " "


engine = create_engine(
    f"postgresql+psycopg2://admin@admin.com:root@localhost:5050/{DATABASE_NAME}"
)

