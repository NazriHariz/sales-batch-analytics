import pandas as pd


def transformations(customer_master, customer_purchases, company_cost):

    try:

        customer_master['JoinDate'] = pd.to_datetime(customer_master['JoinDate'])
        customer_purchases['PurchaseDate'] = pd.to_datetime(customer_purchases['PurchaseDate'])

        customer_master['CustCode'] = customer_master['CustCode'].str.strip().str.upper()
        customer_purchases['CustomerRef'] = customer_purchases['CustomerRef'].str.strip().str.upper()

        #process customer purchases
        customer_purchases['Month'] = customer_purchases['PurchaseDate'].dt.month
        customer_purchases['Year'] = customer_purchases['PurchaseDate'].dt.year
        customer_purchases["YearMonth"] = customer_purchases["PurchaseDate"].values.astype("datetime64[M]")
        customer_purchases['Revenue'] = customer_purchases['PricePerUnit'] * customer_purchases['Qty']

        def custTenure(joindate):
            if joindate == "UNKNOWN":
                return "UNKNOWN"
            else:
                return (pd.to_datetime('today') - pd.to_datetime(joindate)).days

        customer_master['Month'] = customer_master['JoinDate'].dt.month
        customer_master['Year'] = customer_master['JoinDate'].dt.year
        customer_master['Day'] = customer_master['JoinDate'].dt.day
        customer_master['CustomerTenureDay'] = customer_master['JoinDate'].apply(custTenure)
        customer_master['CustomerTenureMonth'] = customer_master['CustomerTenureDay'].apply(lambda x: x//30 if x != "UNKNOWN" else "UNKNOWN")

        for column in company_cost.columns:
            if column != 'Year':
                company_cost[column] = company_cost[column].astype(dtype='float64')

        total_sales = customer_purchases.groupby('Year').agg({'Revenue': 'sum'}).reset_index()

        total_sales = total_sales.rename(columns={'Revenue': 'TotalSales'})

        company_cost = company_cost.merge(total_sales, how='inner', left_on='Year', right_on='Year')


        return customer_master, customer_purchases, company_cost
    
    except IndexError as i:
        raise Exception(i)
    except ValueError as v:
        raise Exception(v)
        
    