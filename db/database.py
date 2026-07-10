
import os
from typing import Generator, Optional
from sqlmodel import SQLModel, create_engine, Session
from sqlalchemy import Column
from sqlalchemy.dialects.postgresql import JSONB
from db.models import Job
from utils.logger import logger, setup_logging


# 1. POSTGRES CONNECTION CONFIGURATION
# Replace these values with the ones defined in your docker-compose.yml or docker run command
DB_USER = os.getenv("DB_USER", "dispatch")
DB_PASSWORD = os.getenv("DB_PASSWORD", "dispatch")
# Use "localhost" if running app on host machine, or container name if in docker network
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "dispatchiq")

# Construct the standard PostgreSQL connection string
DATABASE_URL = f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

# 2. CREATE THE ENGINE
engine = create_engine(DATABASE_URL, echo=False)


# 4. INITIALIZE THE DATABASE
def init_db():
    """Create the database and tables inside the Docker container."""
    SQLModel.metadata.create_all(engine)


# 5. SESSION DEPENDENCY
def get_session() -> Generator[Session, None, None]:
    """Provide a transactional database session context."""
    with Session(engine) as session:
        yield session


if __name__ == "__main__":
    print("Connecting to Docker PostgreSQL and creating tables...")
    init_db()
    print("Database tables created successfully!")
