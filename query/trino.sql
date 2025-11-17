SELECT * FROM delta_lake.lakehouse.daily_exposure LIMIT 5;

SELECT 
    date, 
    book, 
    SUM(exposure) AS total_exposure
FROM 
    delta_lake.lakehouse.daily_exposure
GROUP BY 
    date, 
    book
ORDER BY 
    date, 
    book;

SELECT 
    date, 
    book, 
    asset_id, 
    exposure
FROM 
    delta_lake.lakehouse.daily_exposure
WHERE 
    date = '2025-01-02' 
    AND book = 'EQUITY_BOOK_1'
ORDER BY 
    exposure DESC
LIMIT 5;