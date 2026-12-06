
import pandas as pd

# Load the original dataset
df = pd.read_csv("UniPulse/data/raw/studentVle.csv")

print("First 5 records:")
print(df.head())

print("\nDataset information:")
print(df.info())

print("\nDataset shape:")
print(df.shape)

print("\nMissing values:")
print(df.isnull().sum())

print("\nDuplicate records:")
print(df.duplicated().sum())

print("\nStatistical summary:")
print(df.describe())
