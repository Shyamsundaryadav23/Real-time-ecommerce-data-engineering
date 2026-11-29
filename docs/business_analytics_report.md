# Olist E-Commerce — Business Analytics Report

## 1. Objective

The objective of this analysis is to use SQL to understand e-commerce business performance through order analysis, revenue trends, product performance, seller performance, customer behavior, payment preferences, and delivery performance.

- **Database:** PostgreSQL
- **Schema:** `raw`
- **Dataset:** Olist Brazilian E-Commerce Dataset

## 2. Business Analytics Results

### Query 1: Overall Order and Delivery Performance

**Business question:** What is the overall order and delivery performance?

| Metric | Result |
|---|---:|
| Total orders | 99,441 |
| Delivered orders | 96,478 |
| Canceled orders | 625 |
| Shipped orders | 1,107 |
| Unavailable orders | 609 |
| Delivery success rate | 97.02% |

**Insight:** Approximately 97.02% of all recorded orders have delivered status.

### Query 2: Monthly Revenue Analysis

**Business question:** How does revenue change over time?

| Month | Revenue |
|---|---:|
| 2016-09 | 134.97 |
| 2016-10 | 40,325.11 |
| 2017-01 | 111,798.36 |
| 2017-02 | 234,223.40 |
| 2017-03 | 359,198.85 |
| 2017-04 | 340,669.68 |
| 2017-05 | 489,338.25 |
| 2017-06 | 421,923.37 |
| 2017-07 | 481,604.52 |
| 2017-08 | 554,699.70 |
| 2017-09 | 607,399.67 |
| 2017-10 | 648,247.65 |
| 2017-11 | 987,765.37 |
| 2017-12 | 726,033.19 |
| 2018-01 | 924,645.00 |
| 2018-02 | 826,437.13 |
| 2018-03 | 953,356.25 |
| 2018-04 | 973,534.09 |
| 2018-05 | 977,544.69 |
| 2018-06 | 856,077.86 |
| 2018-07 | 867,953.46 |
| 2018-08 | 838,576.64 |

**Insight:** November 2017 recorded the highest monthly revenue at 987,765.37.

**Note:** Revenue is calculated using product item prices for delivered orders, excluding freight.

### Query 3: Top 10 Products by Revenue

**Business question:** Which products generate the highest revenue?

| Rank | Product ID | Category | Units sold | Revenue |
|---:|---|---|---:|---:|
| 1 | `bb50f2e236e5eea0100680137654686c` | `beleza_saude` | 194 | 63,560.00 |
| 2 | `6cdd53843498f92890544667809f1595` | `beleza_saude` | 153 | 53,652.30 |
| 3 | `d6160fb7873f184099d9bc95e30376af` | `pcs` | 33 | 45,949.35 |
| 4 | `d1c427060a0f73f6b889a5c7c61f2ac4` | `informatica_acessorios` | 332 | 45,620.56 |
| 5 | `99a4788cb24856965c36a24e339b6058` | `cama_mesa_banho` | 477 | 42,049.66 |
| 6 | `3dd2a17168ec895c781a9191c1e95ad7` | `informatica_acessorios` | 272 | 40,782.80 |
| 7 | `25c38557cf793876c5abdd5931f922db` | `bebes` | 38 | 38,907.32 |
| 8 | `5f504b3a1c75b73d6151be81eb05bdc9` | `cool_stuff` | 63 | 37,733.90 |
| 9 | `53b36df67ebb7c41585e8d54d6772e08` | `relogios_presentes` | 32 | 37,454.63 |
| 10 | `aca2eb7d00ea1a7b8ebd4e68314663af` | `moveis_decoracao` | 520 | 37,104.30 |

**Insight:** The highest-revenue product generated 63,560.00 from 194 units sold.

### Query 4: Top 10 Sellers by Revenue

**Business question:** Which sellers generate the highest revenue?

| Rank | City | State | Items sold | Orders | Revenue |
|---:|---|---|---:|---:|---:|
| 1 | guariba | SP | 1,148 | 1,124 | 226,987.93 |
| 2 | lauro de freitas | BA | 400 | 348 | 217,940.44 |
| 3 | ibitinga | SP | 1,949 | 1,772 | 196,882.12 |
| 4 | sumare | SP | 579 | 578 | 190,917.14 |
| 5 | itaquaquecetuba | SP | 1,355 | 973 | 186,570.05 |
| 6 | barueri | SP | 322 | 319 | 165,981.49 |
| 7 | piracicaba | SP | 1,548 | 1,311 | 159,816.87 |
| 8 | sao paulo | SP | 1,155 | 1,145 | 139,658.69 |
| 9 | sao paulo | SP | 1,420 | 910 | 138,208.56 |
| 10 | sao paulo | SP | 1,472 | 1,261 | 131,836.71 |

**Insight:** The top seller generated 226,987.93 in product sales value.

### Query 5: Top 10 Product Categories by Revenue

**Business question:** Which product categories contribute the most revenue?

| Rank | Category | Items sold | Orders | Revenue |
|---:|---|---:|---:|---:|
| 1 | `health_beauty` | 9,465 | 8,647 | 1,233,131.72 |
| 2 | `watches_gifts` | 5,859 | 5,495 | 1,166,176.98 |
| 3 | `bed_bath_table` | 10,953 | 9,272 | 1,023,434.76 |
| 4 | `sports_leisure` | 8,431 | 7,530 | 954,852.55 |
| 5 | `computers_accessories` | 7,644 | 6,530 | 888,724.61 |
| 6 | `furniture_decor` | 8,160 | 6,307 | 711,927.69 |
| 7 | `housewares` | 6,795 | 5,743 | 615,628.69 |
| 8 | `cool_stuff` | 3,718 | 3,559 | 610,204.10 |
| 9 | `auto` | 4,140 | 3,810 | 578,966.65 |
| 10 | `toys` | 4,030 | 3,804 | 471,286.48 |

**Insight:** Health & Beauty generated the highest revenue, while Bed, Bath & Table recorded the highest item volume among these categories.

### Query 6: Payment Method Analysis

**Business question:** Which payment methods are most commonly used?

| Payment method | Payment records | Unique orders | Total payment value | Average payment | Average installments |
|---|---:|---:|---:|---:|---:|
| Credit card | 74,586 | 74,304 | 12,101,094.88 | 162.24 | 3.50 |
| Boleto | 19,191 | 19,191 | 2,769,932.58 | 144.33 | 1.00 |
| Voucher | 5,493 | 3,679 | 343,013.19 | 62.45 | 1.00 |
| Debit card | 1,486 | 1,485 | 208,421.12 | 140.26 | 1.00 |

**Insight:** Credit cards are the dominant payment method by transaction volume and payment value.

### Query 7: Repeat Customer Analysis

**Business question:** How many customers make multiple purchases?

| Customer type | Customers | Delivered orders | Average orders/customer |
|---|---:|---:|---:|
| One-time customer | 90,557 | 90,557 | 1.00 |
| Repeat customer | 2,801 | 5,921 | 2.11 |

**Insight:** Approximately 3% of customers in this analysis made multiple delivered purchases.

The analysis uses `customer_unique_id` to identify underlying unique customers.

### Query 8: Late Delivery Analysis

**Business question:** How many delivered orders arrived later than estimated?

| Delivery status | Orders | Percentage |
|---|---:|---:|
| On-time or early | 88,644 | 91.89% |
| Late delivery | 7,826 | 8.11% |
| **Total analyzed** | **96,470** | **100%** |

Average delay for late deliveries: **9.55 days**.

**Insight:** 91.89% of analyzed delivered orders arrived on or before the estimated delivery date.

**Note:** Eight delivered orders were excluded because one or both delivery timestamps were missing.

### Query 9: Month-over-Month Revenue Growth

**Business question:** How does revenue grow or decline compared with the previous month?

| Month | Revenue | Previous month revenue | Growth |
|---|---:|---:|---:|
| 2017-02 | 234,223.40 | 111,798.36 | 109.51% |
| 2017-03 | 359,198.85 | 234,223.40 | 53.36% |
| 2017-04 | 340,669.68 | 359,198.85 | -5.16% |
| 2017-05 | 489,338.25 | 340,669.68 | 43.64% |
| 2017-06 | 421,923.37 | 489,338.25 | -13.78% |
| 2017-07 | 481,604.52 | 421,923.37 | 14.15% |
| 2017-08 | 554,699.70 | 481,604.52 | 15.18% |
| 2017-09 | 607,399.67 | 554,699.70 | 9.50% |
| 2017-10 | 648,247.65 | 607,399.67 | 6.73% |
| 2017-11 | 987,765.37 | 648,247.65 | 52.37% |
| 2017-12 | 726,033.19 | 987,765.37 | -26.50% |
| 2018-01 | 924,645.00 | 726,033.19 | 27.36% |
| 2018-02 | 826,437.13 | 924,645.00 | -10.62% |
| 2018-03 | 953,356.25 | 826,437.13 | 15.36% |
| 2018-04 | 973,534.09 | 953,356.25 | 2.12% |
| 2018-05 | 977,544.69 | 973,534.09 | 0.41% |
| 2018-06 | 856,077.86 | 977,544.69 | -12.43% |
| 2018-07 | 867,953.46 | 856,077.86 | 1.39% |
| 2018-08 | 838,576.64 | 867,953.46 | -3.38% |

**Insight:** November 2017 had a 52.37% revenue increase compared with October 2017. December 2017 recorded a 26.50% decline.

**Note:** Growth is `NULL` when there is no previous month or the previous month's revenue is zero. Very large percentages from low-revenue months should be interpreted carefully.

### Query 10: Top Customers by Spending

**Business question:** Who are the highest-spending customers?

| Rank | City | State | Orders | Items | Spending |
|---:|---|---|---:|---:|---:|
| 1 | rio de janeiro | RJ | 1 | 8 | 13,440.00 |
| 2 | araruama | RJ | 2 | 2 | 7,388.00 |
| 3 | vila velha | ES | 1 | 4 | 7,160.00 |
| 4 | campo grande | MS | 1 | 1 | 6,735.00 |
| 5 | vitoria | ES | 1 | 1 | 6,729.00 |
| 6 | marilia | SP | 1 | 1 | 6,499.00 |
| 7 | divinopolis | MG | 1 | 6 | 5,934.60 |
| 8 | maua | SP | 1 | 1 | 4,690.00 |
| 9 | joao pessoa | PB | 1 | 2 | 4,590.00 |
| 10 | niteroi | RJ | 1 | 2 | 4,400.00 |

**Insight:** The highest-spending customer generated 13,440.00 in product sales value across eight items.

## 3. SQL Concepts Practiced

- `SELECT`, `WHERE`, `ORDER BY`
- `GROUP BY` and `HAVING`
- `INNER JOIN` and `LEFT JOIN`
- `COUNT`, `SUM`, `AVG`
- `COUNT DISTINCT`
- `CASE` statements
- Common Table Expressions (CTEs)
- `DATE_TRUNC` and `TO_CHAR`
- Window functions
- `LAG`
- `FILTER`
- `COALESCE`
- `EXTRACT` and timestamp calculations
- `GENERATE_SERIES`

## 4. Conclusion

The analysis demonstrates how SQL can be used to transform raw e-commerce records into meaningful business insights.

The queries covered sales performance, product and seller rankings, payment preferences, customer retention, delivery performance, and revenue trends.

These analytical foundations will support the next stage of the project: building scalable batch and streaming data pipelines using Python, PySpark, AWS, and orchestration tools.
