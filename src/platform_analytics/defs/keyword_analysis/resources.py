import os
import psycopg2
from dagster import ConfigurableResource


class PaymentResource(ConfigurableResource):
    """
    PostgreSQL resource that pulls configuration from environment variables.
    Fallback defaults provided for local development.
    """

    host: str = os.getenv("PG_HOST", "postgresql-83016-0.cloudclusters.net")
    port: int = int(os.getenv("PG_PORT", "18619"))
    dbname: str = os.getenv("PG_DB", "payment")
    user: str = os.getenv("PG_USER", "manpreetsingh25")
    password: str = os.getenv("PG_PASS", "bedindustries25")

    def get_connection(self):
        return psycopg2.connect(
            host=self.host,
            port=self.port,
            dbname=self.dbname,
            user=self.user,
            password=self.password,
        )
