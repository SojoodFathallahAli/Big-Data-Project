
import pandas as pd

# Load the original dataset
df = pd.read_csv("UniPulse/data/raw/studentVle.csv")

# Display the first 5 records
print("First 5 records:")
print(df.head())

# Display dataset information
print("\nDataset information:")
print(df.info())

# Display number of rows and columns
print("\nDataset shape:")
print(df.shape)

# Check missing values
print("\nMissing values:")
print(df.isnull().sum())

# Check duplicate records
print("\nDuplicate records:")
print(df.duplicated().sum())

# Display statistical information
print("\nStatistical summary:")
print(df.describe())
