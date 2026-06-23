import os

from sqlalchemy import create_engine, MetaData

DATABASE_URL = os.environ.get(
    "POSTGRES_URL",
    "postgresql://manpreetsingh25:bedindustries25@postgresql-206383-0.cloudclusters.net:10051/test"
)

engine = create_engine(DATABASE_URL, future=True)
metadata = MetaData()


def init_db():
    # pass
    metadata.create_all(engine)
