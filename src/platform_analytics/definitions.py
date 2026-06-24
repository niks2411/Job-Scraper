from pathlib import Path
from dotenv import load_dotenv
from dagster import definitions, load_from_defs_folder

# Load environment variables from .env file
load_dotenv(dotenv_path=Path(__file__).parent.parent.parent / ".env")

@definitions
def defs():
    return load_from_defs_folder(path_within_project=Path(__file__).parent)
