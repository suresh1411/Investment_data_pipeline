
MERGE `suresh-dataengineering.Golden_layer.Customers_curated_data` T
USING (
  SELECT *
  FROM `suresh-dataengineering.Silver_layer.customers_stage_data`
  WHERE Customer_Id IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY Customer_Id
    ORDER BY Loaded_timestamp DESC
  ) = 1
) S
ON T.Customer_Id = S.Customer_Id
AND T.Is_Current = TRUE
WHEN MATCHED AND (
  T.Customer_name IS DISTINCT FROM S.Customer_name
  OR T.Email IS DISTINCT FROM S.Email
  OR T.Phone IS DISTINCT FROM S.Phone
  OR T.Address_ IS DISTINCT FROM S.Address_
  OR T.Join_date IS DISTINCT FROM S.Join_date
  OR t.Team_id IS DISTINCT FROM S.Team_id
)
THEN UPDATE SET
  T.Is_Current = FALSE,
  T.Effective_End_Date = CURRENT_TIMESTAMP();


  MERGE `suresh-dataengineering.Golden_layer.Products_curated_data` T
  using (select *from `suresh-dataengineering.Silver_layer.Products_stage_data` 
  WHERE SAFE_CAST(Product_id as INT64) AS Product_id IS NOT NULL
  ROW_NUMBER() OVER(PARTITION BY Product_id ORDER BY Loaded_timestamp DESC)=1) S
  ON T.Product_id=S.Product_id 
  WHEN MATCHED AND (
  T.Product_name IS DISTINCT FROM S.Product_name,
  T.Category IS DISTINCT FROM S.Category,
  T.Loaded_timestamp IS DISTINCT FROM S.Loaded_timestamp)
  THEN UPDATE SET
  T.Is_Current=FALSE,
  T.Effective_End_Date=CURRENT_TIMESTAMP()

  

