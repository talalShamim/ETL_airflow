
import pandas as pd
from sqlalchemy import create_engine
import math
from sqlalchemy import text

# --- CONFIGURATION ---
CHUNK_SIZE = 100000
RAW_TABLE = "extraction.raw_data"
STAGING_TABLE = "presentation_layer.staging"
DQC_PATH = '/data/dqc_rules.csv'

# Mapping for renaming columns
column_rename_map = {
    "_STATE": "State",
    "FMONTH": "Interview_Month",
    "IDATE": "Interview_Date",
    "IMONTH": "Interview_Month_Num",
    "IDAY": "Interview_Day",
    "IYEAR": "Interview_Year",
    "DISPCODE": "Disposition_Code",
    "SEQNO": "Sequence_Number",
    "_PSU": "Primary_Sampling_Unit",
    "CTELENUM": "Cell_Telephone_Available",
    "PVTRESD1": "Private_Residence",
    "COLGHOUS": "College_Housing",
    "LANDLINE": "Uses_Landline",
    "CELLFON3": "Uses_Cell_Phone",
    "CADULT": "Cell_Adult_Respondent",
    "PVTRESD1": "Private_Residence_V2",
    "GENHLTH": "General_Health",
    "PHYSHLTH": "Physical_Health_Days",
    "MENTHLTH": "Mental_Health_Days",
    "POORHLTH": "Poor_Health_Impact",
    "HLTHPLN1": "Has_Health_Plan",
    "PERSDOC2": "Personal_Doctor",
    "MEDCOST": "Medical_Cost_Issue",
    "CHECKUP1": "Last_Checkup",
    "BPHIGH4": "High_Blood_Pressure",
    "BPMEDS": "Taking_BP_Meds",
    "CHOLCHK": "Cholesterol_Checked",
    "TOLDHI2": "Told_High_Cholesterol",
    "CVDINFR4": "Ever_Had_Heart_Attack",
    "CVDCRHD4": "Coronary_Heart_Disease",
    "CVDSTRK3": "Ever_Had_Stroke",
    "ASTHMA3": "Has_Asthma",
    "ASTHNOW": "Asthma_Current",
    "CHCSCNCR": "Had_Skin_Cancer",
    "CHCOCNCR": "Had_Other_Cancer",
    "CHCCOPD1": "Has_COPD",
    "HAVARTH3": "Has_Arthritis",
    "ADDEPEV2": "Ever_Diagnosed_Depression",
    "CHCKIDNY": "Has_Kidney_Disease",
    "DIABETE3": "Diabetes_Status",
    "SEX": "Sex",
    "MARITAL": "Marital_Status",
    "EDUCA": "Education_Level",
    "RENTHOM1": "Home_Ownership",
    "EMPLOY1": "Employment_Status",
    "CHILDREN": "Num_Children",
    "INCOME2": "Household_Income",
    "WEIGHT2": "Weight_Pounds",
    "HEIGHT3": "Height_Inches",
    "NUMHHOL2": "Household_Occupants",
    "NUMPHON2": "Phone_Lines",
    "CPDEMO1": "Demo_Cell_Phone",
    "VETERAN3": "Is_Veteran",
    "EMPLOY1": "Employment_Status_Alt",
    "PREGNANT": "Is_Pregnant",
    
    "BLIND": "Is_Blind",
    "DECIDE": "Cognitive_Difficulty",
    "DIFFWALK": "Walking_Difficulty",
    "DIFFDRES": "Dressing_Difficulty",
    "DIFFALON": "Independent_Difficulty",
    "SMOKE100": "Smoked_100_Cigs",
    "SMOKDAY2": "Smoking_Frequency",
    "STOPSMK2": "Attempted_Quit_Smoking",
    "LASTSMK2": "Last_Smoked",
    "USENOW3": "Currently_Uses_Tobacco",
    "ALCDAY5": "Alcohol_Days",
    "AVEDRNK2": "Avg_Drinks_Per_Day",
    "DRNK3GE5": "Binge_Drinking_Times",
    "MAXDRNKS": "Max_Drinks_Occasion",
    "FRUIT1": "Fruit_Servings_Per_Day",
    "FRUITJU1": "Fruit_Juice_Per_Day",
    "VEGETAB1": "Vegetables_Per_Day",
    "EXERANY2": "Any_Physical_Activity",
    "EXRACT11": "Activity_Type_1",
    "EXEROFT1": "Activity_Freq_1",
    "EXERHMM1": "Activity_Duration_1",
    "EXRACT21": "Activity_Type_2",
    "EXEROFT2": "Activity_Freq_2",
    "EXERHMM2": "Activity_Duration_2",
    "STRENGTH": "Strength_Training_Freq",
    "SEATBELT": "Seatbelt_Usage",
    "FLUSHOT6": "Flu_Shot",
    "PNEUVAC3": "Pneumonia_Shot",
    "HIVTST6": "HIV_Test",
    "TETANUS": "Tetanus_Shot",
    "HPVADVC2": "HPV_Vaccine_Advice",
    "HPVADSHT": "HPV_Vaccine_Received",
    "SHINGLE2": "Shingles_Vaccine",
    "FLSHTMY2": "Flu_Shot_MonthYear",
    "QSTVER": "Questionnaire_Version",
}


def convert_dtypes(df, dqc_df):
    for _, row in dqc_df.iterrows():
        col, dtype, allowed_vals, null_ok = row["Column_Name"], row["Data_Type"], row["Allowed_Values"], row["Null_Allowed"]

        if col not in df.columns:
            continue

        if dtype.lower() == "int":
            df[col] = pd.to_numeric(df[col], errors='coerce').astype("Int64")
        elif dtype.lower() == "float":
            df[col] = pd.to_numeric(df[col], errors='coerce')
        elif dtype.lower() == "string":
            df[col] = df[col].astype(str)
        elif dtype.lower() == "boolean":
            df[col] = df[col].astype("boolean")

        if null_ok.lower() == "no":
            df = df[df[col].notnull()]

        if pd.notna(allowed_vals):
            allowed_vals_list = [v.strip() for v in str(allowed_vals).split(",")]
            df = df[df[col].astype(str).isin(allowed_vals_list)]

    return df

def run():
    print("Starting optimized load from raw to presentation...")

    # Load DQC once
    dqc_df = pd.read_csv(DQC_PATH)

    # Connect to Postgres once
    engine = create_engine("postgresql://postgres:postgres@localhost:5432/Raw_data")

    # Get total rows
    with engine.connect() as conn:
        total_rows = conn.execute(text(f"SELECT COUNT(*) FROM {RAW_TABLE}")).scalar()
        print(f"Total rows to process: {total_rows}")

    num_chunks = math.ceil(total_rows / CHUNK_SIZE)
# Normalize to actual DB column names
    selected_cols = [col.upper() for col in column_rename_map.keys()]
    quoted_columns = ", ".join([f'"{col}"' for col in selected_cols])

    for i in range(num_chunks):
        offset = i * CHUNK_SIZE
        print(f"\nProcessing chunk {i+1}/{num_chunks} (offset {offset})...")

        query = f"SELECT {quoted_columns} FROM {RAW_TABLE} OFFSET {offset} LIMIT {CHUNK_SIZE}"
        df = pd.read_sql(query, engine)

        # Rename and convert
        df.rename(columns=column_rename_map, inplace=True)
        df = convert_dtypes(df, dqc_df)

        # Append to staging/presentation layer
        df.to_sql("Raw_data", con=engine, schema="transformation", if_exists="replace", index=False)
        print(f" Chunk {i+1} inserted ({len(df)} rows).")

    print(" All chunks processed successfully.")

def main():
    run()

if __name__ == "__main__":
    run()
