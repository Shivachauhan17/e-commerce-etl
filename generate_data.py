import pandas as pd
import random
from faker import Faker
from datetime import datetime,timedelta

fake=Faker('en_IN')
random.seed(42)
Faker.seed(42)


PRODUCTS = [
    {"product_id": "P001", "product_name": "Laptop",       "category": "Electronics", "base_price": 75000},
    {"product_id": "P002", "product_name": "Headphones",   "category": "Electronics", "base_price": 3000},
    {"product_id": "P003", "product_name": "T-Shirt",      "category": "Clothing",    "base_price": 500},
    {"product_id": "P004", "product_name": "Jeans",        "category": "Clothing",    "base_price": 1500},
    {"product_id": "P005", "product_name": "Coffee Maker", "category": "Kitchen",     "base_price": 4500},
    {"product_id": "P006", "product_name": "Blender",      "category": "Kitchen",     "base_price": 2500},
    {"product_id": "P007", "product_name": "Book",         "category": "Education",   "base_price": 300},
    {"product_id": "P008", "product_name": "Backpack",     "category": "Accessories", "base_price": 1200},
]


STATUSES= ["completed", "completed", "completed", "pending", "cancelled", "returned"]
PAYMENT_METHODS= ["credit_card", "debit_card", "upi", "net_banking", "cash_on_delivery"]
CITIES= ["Delhi", "Mumbai", "Bangalore", "Hyderabad", "Chennai", "Pune", "Kolkata", "Jaipur"]



def generate_orders(num_records=1000):
    orders=[]
    today=datetime.today()

    for i in range(1,num_records+1):
        product=random.choice(PRODUCTS)
        quantity=random.randint(1,5)

        #price variation per order
        price_factor=random.uniform(0.9,1.1)
        unit_price=round(product["base_price"]*price_factor,2)
        total_amount = round(unit_price * quantity, 2)

        #assume order happened in the last 30 days
        days_ago   = random.randint(0, 30)
        order_date = (today - timedelta(days=days_ago)).strftime("%Y-%m-%d")

        #keep 5% email as null to handle in glue
        customer_email = fake.email() if random.random() > 0.05 else None
        #keep 3% cities value as null to handle in glue
        city = random.choice(CITIES) if random.random() > 0.03 else None
        
        orders.append({
            "order_id":       f"ORD{i:05d}",
            "customer_id":    f"CUST{random.randint(1000, 9999)}",
            "customer_name":  fake.name(),
            "customer_email": customer_email,
            "city":           city,
            "product_id":     product["product_id"],
            "product_name":   product["product_name"],
            "category":       product["category"],
            "quantity":       quantity,
            "unit_price":     unit_price,
            "total_amount":   total_amount,
            "payment_method": random.choice(PAYMENT_METHODS),
            "order_status":   random.choice(STATUSES),
            "order_date":     order_date,
        })

    return pd.DataFrame(orders)

if __name__=="__main__":
    df=generate_orders(1000)
    output_path="data/orders_raw.csv"

    with open(output_path,"w") as f:
        df.to_csv(f,index=False)

    print(f"saved {len(df)} rows to {output_path}")