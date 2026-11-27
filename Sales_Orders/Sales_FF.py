import time
import requests
import base64
import datetime
import csv
import pandas as pd
from dateutil import parser
import pytz
import logging
import os
from concurrent.futures import ThreadPoolExecutor

#Set up log
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

#API config
BASE_URL = 'https://api.cin7.com/api/v1/SalesOrders'
FIELDS = 'id, reference, customerOrderNo, salesReference, invoiceDate, estimatedDeliveryDate, company, firstName,' \
'lastName, projectName, source, currencyCode, currencyRate, lineItems, discountTotal, completedDate, invoiceNumber, taxStatus, taxRate, ' \
'productTotal, freightTotal, surcharge, total'
ROWS_PER_PAGE = 250

#Set user credentials
ARL_KEY = os.environ["ARL_KEY"]
ARIB_KEY = os.environ["ARIB_KEY"]
ARNL_KEY = os.environ["ARNL_KEY"]
ARF_KEY = os.environ["ARF_KEY"]

USERS = [
    {"username":"AlbertRogerUK", "key": ARL_KEY},
    {"username":"AlbertRogerIberiEU", "key": ARIB_KEY},
    {"username":"AlbertRogerNetheEU", "key": ARNL_KEY},
    {"username":"AlbertRogerFrancEU", "key": ARF_KEY}
]

def get_auth_header(username, key):
    credentials = f"{username}:{key}"
    encoded_credentials = base64.b64encode(credentials.encode('utf-8')).decode('utf-8')
    return {'Authorization': f'Basic {encoded_credentials}', 'Content-Type': 'application/json'}

#API call function
def call_api(url, headers):
    try:
        response = requests.get(url, headers=headers)
        response.raise_for_status()
        return response.json(), None
    except requests.RequestException as e:
        return None, str(e)
    
#Parse date function
def parse_date(date_string):
    if not date_string:
        return None
    
    try:
        parsed_date = parser.parse(date_string)
        if parsed_date.tzinfo is None or parsed_date.tzinfo.utcoffset(parsed_date) is None:
            parsed_date = pytz.utc.localize(parsed_date)
        else:
            parsed_date = parsed_date.astimezone(pytz.utc)
        return parsed_date
    except ValueError as e:
        #Catch date parse errors
        logging.warning(f"Failed to parse date: {date_string}. Error: {e}")
        return None
    except Exception as e:
        #Catch and log other exceptions
        logging.error(f"Unexpected error parsing date: {date_string}. Error: {e}")
        return None

def to_float(value, default=0.0):
    try:
        return float(value) if value not in (None, '') else default
    except (TypeError, ValueError):
        return default

def calculate_total_excl(so):
    total = to_float(so.get('total'))
    tax_status = (so.get('taxStatus') or '').strip().lower()

    if tax_status == 'incl':
        # Prices include tax: take the tax back out of the total
        rate = to_float(so.get('taxRate'))
        if rate > 1:          # handle 20 vs 0.20
            rate = rate / 100
        return round(total / (1 + rate), 4) if rate else round(total, 4)

    if tax_status == 'exempt':
        return round(total, 4)

    # 'Excl': prices are entered ex-tax, so rebuild the total from its parts
    return round(
        to_float(so.get('productTotal'))
        + to_float(so.get('freightTotal'))
        + to_float(so.get('surcharge'))
        - to_float(so.get('discountTotal')),
        2,
    )


#Calculate date-time range
def calculate_date_range():
    today = datetime.datetime.now(pytz.utc)
    start_dt = today - datetime.timedelta(days=7)
    start_dt = start_dt.replace(hour=14, minute=0, second=0, microsecond=0)
    end_dt = today
    end_dt = end_dt.replace(hour=13, minute=59, microsecond=999999)
    return start_dt, end_dt

#Check valid orders
def is_valid_sales_orders(sales_orders, start_date, end_date):
    if 'invoiceDate' not in sales_orders:
        logging.warning("Sales order missing 'invoiceDate'.")
        return False
    
    invoice_date = parse_date(sales_orders['invoiceDate'])
    if invoice_date is None:
        logging.warning(f"Failed to parse invoice date for sales order {sales_orders.get('reference', 'Unknown Reference')}.")
        return False
    
    return start_date <= invoice_date <= end_date


def process_sales_orders(sales_orders, user_name):
    line_items = sales_orders.get('lineItems', [])
    currency_rate = float(sales_orders.get('currencyRate', 1))
    invoice_date = parse_date(sales_orders.get('invoiceDate'))
    estimated_delivery_date = parse_date(sales_orders.get('estimatedDeliveryDate'))
    discount_total = sales_orders.get('discountTotal', 0)
    total_excl = calculate_total_excl(sales_orders)

     # Create a dictionary to map full names to abbreviations
    user_abbreviations = {
        "AlbertRogerUK": "ARL",
        "AlbertRogerNetheEU": "ARNL",
        "AlbertRogerFrancEU": "ARF",
        "AlbertRogerIberiEU": "ARIB"
    }
    
    # Get the abbreviation for the user_name, or use the original if not found
    abbreviated_user_name = user_abbreviations.get(user_name, user_name)

    results = []
    num_products = len(line_items)
    
    for item in line_items:
        unit_price = float(item.get('unitPrice', 0))
        discount = float(item.get('discount', 0))
        
        adjusted_unit_price = round(unit_price * currency_rate, 2)
        adjusted_discount = round(discount * currency_rate, 2)
        
        # Distribute discountTotal across all products
        adjusted_discount_total = round((discount_total / num_products) * currency_rate, 2)

        results.append({
            'sourceUser': abbreviated_user_name,
            'reference': sales_orders.get('reference'),
            'invoiceNumber':sales_orders.get('invoiceNumber'),
            'customerOrderNo':sales_orders.get('customerOrderNo'),
            'estimatedDeliveryDate': estimated_delivery_date.strftime('%d/%m/%Y') if invoice_date else '',
            'company': sales_orders.get('company'),
            'firstName': sales_orders.get('firstName'),
            'lastName': sales_orders.get('lastName'),
            'projectName': sales_orders.get('projectName'),
            'channel': sales_orders.get('source'),
            'currencyCode': sales_orders.get('currencyCode'),
            'lineItemcode':item.get('code',''),
            'lineItemName': item.get('name', ''),
            'lineItemQty': item.get('qty', ''),
            'lineItemoption3': item.get('option3',''),
            'lineItemUnitPrice': adjusted_unit_price,
            'lineItemDiscount': adjusted_discount,
            'discountTotal': adjusted_discount_total,            
            'invoiceDate': invoice_date.strftime('%d/%m/%Y') if invoice_date else '',
            'taxStatus': sales_orders.get('taxStatus'),
            'totalExcl': total_excl,
            'totalIncl': sales_orders.get('total')

        })
    
    return results

def process_user(user):
    headers = get_auth_header(user['username'], user['key'])
    start_date, end_date = calculate_date_range()
    all_sales_orders = []
    page = 1
    start_str = start_date.strftime('%Y-%m-%dT%H:%M:%SZ')
    end_str = end_date.strftime('%Y-%m-%dT%H:%M:%SZ')

    while True:
        url = (f"{BASE_URL}"f"?fields={FIELDS}"f"&page={page}"f"&rows={ROWS_PER_PAGE}"f"&where=createdDate>='{start_str}' AND createdDate<='{end_str}'")
        logging.info(f"Fetching page {page} for user {user['username']}...")

        data, error = call_api(url, headers)
        if error:
            logging.error(f"API call failed for user {user['username']}: {error}")
            break

        if not data:
            logging.info(f"No more data to fetch for user {user['username']}.")
            break

        for sales_orders in data:
            try:
                if is_valid_sales_orders(sales_orders, start_date, end_date):
                    all_sales_orders.extend(process_sales_orders(sales_orders, user['username']))
            except Exception as e:
                logging.error(f"Error processing sales order: {sales_orders}. Error: {e}")

        logging.info(f"Page {page} processed for user {user['username']}.")
        page += 1
        time.sleep(0.5)  # Rate limiting

    return all_sales_orders

def main():
    start_date, end_date = calculate_date_range()
    
    fieldnames = ['sourceUser','reference', 'invoiceNumber','customerOrderNo','estimatedDeliveryDate','company', 'firstName', 'lastName', 'projectName', 
                  'channel', 'currencyCode','lineItemcode', 'lineItemName','lineItemQty','lineItemoption3', 'lineItemUnitPrice', 'lineItemDiscount', 'discountTotal','invoiceDate',
                  'taxStatus', 'totalExcl', 'totalIncl']
    
    file_name = f"Sales_Orders_Fridays_{start_date.strftime('%Y%m%d')}_{end_date.strftime('%Y%m%d')}.xlsx"

    sheet_name = "Sales Orders"

   
       # Saves it in a temporal file :)
    output_filename = os.path.join("tmp_files", file_name)
    os.makedirs("tmp_files", exist_ok=True)

    all_sales_orders = []
    

   # Process users in parallel
    with ThreadPoolExecutor(max_workers=4) as executor:
        results = executor.map(process_user, USERS)
        for user_sales_orders in results:
            all_sales_orders.extend(user_sales_orders)

    """
    # Write all sales orders to a single CSV file
    with open(output_filename, mode='w', newline='', encoding='utf-8') as csv_file:
        writer = csv.DictWriter(csv_file, fieldnames=fieldnames)
        writer.writeheader()
        for sales_orders in all_sales_orders:
            writer.writerow(sales_orders)
    """

    #Write to xlsx
    df = pd.DataFrame(all_sales_orders, columns=fieldnames)

    with pd.ExcelWriter(output_filename, engine="openpyxl") as writer:
        df.to_excel(writer, sheet_name=sheet_name, index=False)

    logging.info(f"Data successfully written locally at {output_filename}")

# Export the EXACT path for the workflow
    gh_env = os.getenv('GITHUB_ENV')
    output_filename_abs = os.path.abspath(output_filename) 
    output_filename_base = os.path.basename(output_filename)

    if gh_env:
        with open(gh_env, "a") as env_file:
            env_file.write(f"ENV_CUSTOM_DATE_FILE={output_filename_abs}\n")       
            env_file.write(f"ENV_CUSTOM_DATE_FILE_NAME={output_filename_base}\n")

        logging.info(f"Exported ENV_CUSTOM_DATE_FILE={output_filename_abs}")
        logging.info(f"Exported ENV_CUSTOM_DATE_FILE_NAME={output_filename_base}")

    else:
        logging.warning("GITHUB_ENV not set; cannot export ENV_CUSTOM_DATE_FILE.")

if __name__ == "__main__":
    main()