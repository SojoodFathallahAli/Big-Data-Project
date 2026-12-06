
import pandas as pd
from pathlib import Path

# Get project directories
BASE_DIR = Path(__file__).resolve().parent.parent

INPUT_FILE = BASE_DIR / "data" / "raw" / "studentVle.csv"
OUTPUT_FILE = BASE_DIR / "data" / "processed" / "cleaned_studentVle.csv"

# Create output directory if it doesn't exist
OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

print("Loading dataset...")

# Read original dataset
df = pd.read_csv(INPUT_FILE, low_memory=False)

print("Original dataset shape:", df.shape)

# Expected columns
required_columns = [
    "code_module",
    "code_presentation",
    "id_student",
    "id_site",
    "date",
    "sum_click"
]

# Check that all required columns exist
missing_columns = set(required_columns) - set(df.columns)

if missing_columns:
    raise ValueError(f"Missing columns: {missing_columns}")

# Keep only the required columns
df = df[required_columns].copy()

# Convert numeric columns
numeric_columns = [
    "id_student",
    "id_site",
    "date",
    "sum_click"
]

for column in numeric_columns:
    df[column] = pd.to_numeric(df[column], errors="coerce")

# Remove records with missing required values
before_missing = len(df)
df = df.dropna(subset=required_columns)
removed_missing = before_missing - len(df)

# Remove duplicate records
before_duplicates = len(df)
df = df.drop_duplicates()
removed_duplicates = before_duplicates - len(df)

# Remove records with invalid negative click counts
before_invalid = len(df)
df = df[df["sum_click"] >= 0]
removed_invalid = before_invalid - len(df)

# Convert numeric columns to integers
for column in numeric_columns:
    df[column] = df[column].astype("int64")

# Save cleaned dataset
df.to_csv(OUTPUT_FILE, index=False)

# Display cleaning report
print("\n========== CLEANING REPORT ==========")
print("Original records:", before_missing)
print("Missing records removed:", removed_missing)
print("Duplicate records removed:", removed_duplicates)
print("Invalid records removed:", removed_invalid)
print("Final records:", len(df))
print("Remaining missing values:", df.isnull().sum().sum())
print("Remaining duplicates:", df.duplicated().sum())

print("\nCleaned dataset saved to:")
print(OUTPUT_FILE)

print("\nFirst 5 cleaned records:")
print(df.head())
