from sqlalchemy import create_engine

ENGINE = create_engine("postgresql+psycopg2://admin:admin@localhost:5432/churn")