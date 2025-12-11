import pymysql, pymongo, requests, time, json, os, zipfile
import pandas as pd
from datetime import timedelta, date, datetime
import logging
from ratelimit import limits, sleep_and_retry
import traceback
import pytz

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(r'H:\DRIVE\my_all_projects\meesho_sales_return\MEESHO_PAYMENT\meesho_payment.log'),
        logging.StreamHandler()
    ]
)

# Rate limiting decorator
ONE_MINUTE = 60
MAX_REQUESTS_PER_MINUTE = 30

@sleep_and_retry
@limits(calls=MAX_REQUESTS_PER_MINUTE, period=ONE_MINUTE)
def rate_limited_request(session, url, method='GET', **kwargs):
    return session.request(method, url, **kwargs)

def iso_date(date_str):
    if pd.isnull(date_str):
        return None
    parsed_date = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=pytz.UTC)
    return parsed_date  # Return as a datetime object



def sql_safe(val):
    if isinstance(val, datetime):
        return val.strftime('%Y-%m-%d %H:%M:%S')
    return val

def serialize_value(v):
    if isinstance(v, dict):
        return json.dumps(v, default=str)
    if isinstance(v, datetime):
        return v.strftime('%Y-%m-%d %H:%M:%S')
    return v

def clean_nan_values(record):
    import pandas as pd
    cleaned = {}
    for k, v in record.items():
        if pd.isna(v):
            if isinstance(v, (int, float)) or (isinstance(v, str) and v.replace('.', '', 1).isdigit()):
                cleaned[k] = 0
            else:
                cleaned[k] = ''
        else:
            cleaned[k] = v
    return cleaned

def clean_sql_datetimes(record, datetime_fields=None):
    if datetime_fields is None:
        datetime_fields = [
            'paymentDate', 'OrderDate', 'date', 'invoice_date', 'payment_date'
        ]
    for field in datetime_fields:
        if field in record and (record[field] == '' or record[field] == '0'):
            record[field] = None
    return record

import pymysql
from contextlib import closing

def get_table_columns(cursor, table_name):
    cursor.execute(f"SHOW COLUMNS FROM {table_name}")
    return set(row[0] for row in cursor.fetchall())

def process_payments(data_payment, userid):
    try:
        
        with closing(pymysql.connect(
            host="3.6.244.157", user="root", password="evanik@2019",
            database=f"invento_{userid}", autocommit=False
        )) as db_conn, closing(db_conn.cursor()) as cursor:

            columns_in_table = get_table_columns(cursor, "payments_process")
            where_keys = ["OrderItemID", "transaction_id", "OrderId", "created_by", "reference_no", "SettlementValue"]
            total, success, failed = 0, 0, 0

            iterable = data_payment.values() if isinstance(data_payment, dict) else data_payment
            
            for key in iterable:
                total += 1
                print(total)
                import json

                try:
                    filtered_key = {k: v for k, v in key.items() if k in columns_in_table}
                    filtered_key = clean_sql_datetimes(filtered_key)

                    # Convert bad datetime strings to None (NULL in SQL)
                    for dt_field in ["date", "paymentDate", "OrderDate"]:  # add any other datetime columns here
                        if filtered_key.get(dt_field) in ("None", None, "", "null"):
                            filtered_key[dt_field] = None

                    # Convert dict/list values to JSON strings
                    for k, v in filtered_key.items():
                        if isinstance(v, (dict, list)):
                            filtered_key[k] = json.dumps(v, default=str)

                    where_clause = ' AND '.join(f"{k}=%s" for k in where_keys)
                    where_values = [filtered_key.get(k) for k in where_keys]  # no str()

                    cursor.execute(f"SELECT transaction_id FROM payments_process WHERE {where_clause}", where_values)
                    existing = cursor.fetchone()

                    if existing:
                        update_fields = ', '.join(f"{k}=%s" for k in filtered_key.keys())
                        sql = f"UPDATE payments_process SET {update_fields} WHERE {where_clause}"
                        cursor.execute(sql, list(filtered_key.values()) + where_values)
                    else:
                        columns = ', '.join(filtered_key.keys())
                        placeholders = ', '.join(['%s'] * len(filtered_key))
                        update_fields = ', '.join([f"{k}=VALUES({k})" for k in filtered_key.keys() if k not in where_keys])
                        sql = f"INSERT INTO payments_process ({columns}) VALUES ({placeholders}) ON DUPLICATE KEY UPDATE {update_fields}"
                        cursor.execute(sql, list(filtered_key.values()))

                    success += 1

                except Exception as inner_e:
                    print(f"Failed record: {inner_e}")
                    failed += 1


            db_conn.commit()
            print(f"Processed: {total}, Success: {success}, Failed: {failed}")

    except Exception as outer_e:
        print(f"DB Connection error: {outer_e}")


def get_meesho_payment(mongoclient, userid, ChannelID, file_name, sellerId, db_conn):
    # Ensure FSN and SKUCode columns support full Unicode (utf8mb4)
    # try:
    #     with db_conn.cursor() as cursor:
    #         cursor.execute("ALTER TABLE sales MODIFY FSN VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;")
    #         cursor.execute("ALTER TABLE sales MODIFY SKUCode VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;")
    #         cursor.execute("ALTER TABLE sales MODIFY Product VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;")

    #         db_conn.commit()
    # except Exception as e:
    #     print(f"Warning: Could not alter FSN/SKUCode columns for utf8mb4: {e}")

    # Fetch sellerId from invento_{UserID}.channels if not provided
    channelInfo = {}
    try:
        with db_conn.cursor() as cursor:
            db_name = f"invento_{userid}"
            cursor.execute(f"USE {db_name}")  # Switch to the correct database
            cursor.execute("SELECT id, sellerId, displayName, mobileNumber, emailid, pincode FROM channels WHERE  TYPE =  'meesho' and id = %s order by last_sync asc limit 1", (ChannelID,))
            row = cursor.fetchone()
            if row:
                seller_id = row[1]
                channelInfo[seller_id] = {
                    'channel_id': row[0],
                    'sellerId': row[1],
                    'channel_name': 'meesho',
                    'display_name': row[2],
                    'mobile_number': row[3],
                    'emailId': row[4],
                    'pincode': row[5],
                }
    except Exception as e:
        print(f"Error fetching sellerId: {e}")
        return

    database_name = f"evanik_{userid}"
    database = mongoclient[database_name]
    Paymentcollection = database["payments"]
    Salescollection = database["sales"]

    target_dir = r"H:\DRIVE\my_all_projects\meesho_sales_return\MEESHO_PAYMENT\meesho_payment_file\\"
    order_csv_path = os.path.join(target_dir, file_name)

    # Fast Excel reading using pandas, handle short sheets
    import pandas as pd
    final = {}
    excel_file = pd.ExcelFile(order_csv_path)
    for sheet in excel_file.sheet_names:
        df = pd.read_excel(excel_file, sheet_name=sheet, header=None)
        if len(df) < 3:
            # Sheet too short for data, skip or store as empty
            final[sheet] = []
            continue
        df.columns = df.iloc[1]  # Use second row as header (row index 1)
        df = df.iloc[3:]  # Data starts from row 4 (0-based)
        df = df.dropna(how='all')
        records = df.to_dict(orient='records')
        # Clean NaN/NaT values in each record
        cleaned_records = [clean_nan_values(r) for r in records]
        final[sheet] = cleaned_records

    if "Order Payments" in final and final["Order Payments"]:
        NetStettelment = {}
        NEFTLIST = {}
        data_payment = []  # CHANGED: Use list to preserve all rows, even with duplicate OrderIds
        data_payment_json = {}
        dataSale = []
        trasactionID = {}
        count=0
        for csv_pr in final["Order Payments"]:
            if csv_pr.get("Sub Order No"):
                count +=1
                print(count)
                record = {}
                records = {}
                if "protium.co.in" in str(csv_pr.get("Transaction ID", "")):
                    csv_pr["Transaction ID"] = ("Meesho_Protium"+ datetime.strptime(str(csv_pr["Payment Date"]), "%Y-%m-%d").strftime("%Y-%m-%d"))
                # Date parsing
                if isinstance(csv_pr["Payment Date"], datetime):
                    record["date"] = csv_pr["Payment Date"]
                else:
                    try:
                        record["date"] = datetime.strptime(str(csv_pr["Payment Date"]), "%Y-%m-%d %H:%M:%S")
                    except:
                        try:
                            record["date"] = datetime.strptime(str(csv_pr["Payment Date"]), "%Y-%m-%d")
                        except:
                            record['date'] = ''
                if isinstance(csv_pr["Payment Date"], datetime):
                    record["paymentDate"] = csv_pr["Payment Date"]
                else:
                    try:
                        record["paymentDate"] = datetime.strptime(str(csv_pr["Payment Date"]), "%Y-%m-%d %H:%M:%S")
                    except:
                        try:
                            record["paymentDate"] = datetime.strptime(str(csv_pr["Payment Date"]), "%Y-%m-%d")
                        except:
                            record["paymentDate"] =''
                if isinstance(csv_pr["Dispatch Date"], datetime):
                    record["OrderDate"] = csv_pr["Dispatch Date"]
                else:
                    try:
                        record["OrderDate"] = datetime.strptime(str(csv_pr["Dispatch Date"]), "%Y-%m-%d %H:%M:%S")
                    except:
                        try:
                            record["OrderDate"] = datetime.strptime(str(csv_pr["Dispatch Date"]), "%Y-%m-%d")
                        except:
                            record['OrderDate'] = ''
                if not csv_pr.get("Transaction ID"):
                    csv_pr["Transaction ID"] = csv_pr["Payment Date"]
                record["reference_no"] = csv_pr["Transaction ID"]
                record["OrderId"] = csv_pr["Sub Order No"]
                record["OrderItemID"] = csv_pr["Sub Order No"]
                record["type"] = "Meesho"
                record["transaction_id"] = csv_pr["Transaction ID"]
                record["TotalMarketplaceFee"] = sum(
                    [
                        float(csv_pr.get("Meesho Commission (Excl. GST)", 0)),
                        float(csv_pr.get("Return Shipping Charge (Excl. GST)", 0)),
                        float(csv_pr.get("GST Compensation (PRP Shipping)", 0)),
                        float(csv_pr.get("Shipping Charge (Excl. GST)", 0)),
                        float(csv_pr.get("Shipping Charge (Incl. GST)", 0)),
                        float(csv_pr.get("Other Support Service Charges (Excl. GST)", 0)),
                        float(csv_pr.get("Other Support Service Charges Waivers (Excl. GST)", 0)),
                        float(csv_pr.get("IGST on Meesho Commission", 0)),
                        float(csv_pr.get("GST on Shipping Charge", 0)),
                        float(csv_pr.get("IGST on Return Shipping Charge", 0)),
                        float(csv_pr.get("IGST on Net Other Support Service Charges", 0)),
                        float(csv_pr.get("Meesho mall platform fee (excl. GST)", 0)),
                        float(csv_pr.get("GST on Meesho Mall platform fee", 0)),
                    ]
                )
                record["tcs_igst"] = float(csv_pr.get("TCS (IGST)", 0))
                try:
                    record["tcs"] = float(csv_pr.get("TCS", 0))
                except:
                    record["tcs"] = 0.0
                try:
                    record["tds"] = float(csv_pr.get("TDS", 0))
                except:
                    record["tds"] = 0.0
                record["sale_status"] = csv_pr.get("Live Order Status", "")
                record["SettlementValue"] = float(csv_pr.get("Final Settlement Amount", 0))
                record["ProtectionFund"] = float(csv_pr.get("Claims", 0))
                record["SKUCode"] = csv_pr.get("Supplier SKU")
                record["total_items"] = int(csv_pr.get("Quantity", 1))
                record["OrderTotal"] = int(csv_pr.get("Listing Price (Incl. GST & Commission)", 0))
                record["otherFee"] = sum(
                    [
                        float(csv_pr.get("Net Other Support Service Charges (Excl. GST)", 0)),
                        float(csv_pr.get("GST on Net Other Support Service Charges", 0)),
                        float(csv_pr.get("Recovery", 0)),
                        float(csv_pr.get("Meesho mall platform fee (excl. GST)", 0)),
                        float(csv_pr.get("GST on Meesho Mall platform fee", 0)),
                    ]
                )
                record["sellerId"] = sellerId
                record["created_by"] = userid
                record["extra_details"] = csv_pr
                NetStettelment.setdefault(record["transaction_id"], 0)
                NetStettelment[record["transaction_id"]] += record["SettlementValue"]
                NEFTLIST[record["transaction_id"]] = record["transaction_id"]
                # Store all records as separate entries in a list
                data_payment.append(record)
                print("data_payment:  ", len(data_payment))
                if pd.isna(csv_pr['Transaction ID']) == True:
                    csv_pr['Transaction ID'] = ''
                try:
                    trasactionID[datetime.strptime(str(csv_pr["Payment Date"]), "%Y-%m-%d").strftime("%Y-%m-%d")] = csv_pr["Transaction ID"]
                except:
                    trasactionID[str(csv_pr["Payment Date"])] = csv_pr["Transaction ID"]
                # Sale record
                check_csv_order_date = pd.to_datetime(csv_pr["Order Date"])

                if isinstance(check_csv_order_date, datetime):
                    record["date"] = datetime.strptime(csv_pr["Order Date"], "%Y-%m-%d %H:%M:%S")
                    record["invoice_date"] = datetime.strptime(csv_pr["Order Date"], "%Y-%m-%d %H:%M:%S")
                else:
                    record["date"] = record["invoice_date"] = datetime.now()
                records["reference_no"] = csv_pr["Sub Order No"]
                records["OrderId"] = csv_pr["Sub Order No"]
                records["OrderItemID"] = csv_pr["Sub Order No"]
                records["sale_status"] = csv_pr.get("Live Order Status", "")
                records["total_items"] = csv_pr.get("Quantity", 1)
                records["FSN"] = csv_pr.get("Supplier SKU", "")
                records["SKUCode"] = csv_pr.get("Supplier SKU", "")
                records["Product"] = str(csv_pr.get("Product Name", ""))[:100]
                records["total"] = csv_pr.get("Total Sale Amount (Incl. Commission & GST)", 0)
                records["grand_total"] = csv_pr.get("Total Sale Amount (Incl. Commission & GST)", 0)
                records["sellerId"] = sellerId
                records["created_by"] = userid
                dataSale.append(records)

        # Ads Cost logic (simplified, you can expand as needed)
        if "Ads Cost" in final and final["Ads Cost"]:
            ads_cost_list = final["Ads Cost"]
            # Group by deduction_date and OrderItemID (Campaign ID)
            ads_grouped = {}
            for csv_pr in ads_cost_list:
                deduction_date = str(csv_pr.get("Deduction Date"))
                campaign_id = str(csv_pr.get("Campaign ID", ""))
                if deduction_date not in ads_grouped:
                    ads_grouped[deduction_date] = {}
                if campaign_id not in ads_grouped[deduction_date]:
                    ads_grouped[deduction_date][campaign_id] = []
                ads_grouped[deduction_date][campaign_id].append(csv_pr)

            for deduction_date, campaign_dict in ads_grouped.items():
                if deduction_date and deduction_date not in ('0', 'nan', 'NaN', ''):
                    try:
                        parsed_date = datetime.strptime(deduction_date, "%Y-%m-%d")
                        deduction_key = parsed_date.strftime("%Y-%m-%d")
                    except Exception:
                        parsed_date = ''
                        deduction_key = deduction_date
            
                    if deduction_key in trasactionID:
                        for campaign_id, entries in campaign_dict.items():
                            # If multiple entries for same deduction_date and same OrderItemID, sum their Total Ads Cost
                            total_ads_cost = sum(float(e.get("Total Ads Cost", 0)) for e in entries)
                            # If only one entry, just use its value
                            # If multiple entries but different campaign_id, they will be separate
                            csv_pr = entries[0]  # Use the first entry for other fields
                            if "protium.co.in" in str(csv_pr.get("Campaign ID", "")):
                                csv_pr["Campaign ID"] = "Meesho_Protium" + str(deduction_key)
                            try:
                                UniqueId = str(csv_pr["Campaign ID"]) + trasactionID[deduction_key]
                            except:
                                UniqueId = str(csv_pr["Campaign ID"]) + trasactionID[deduction_key].strftime('%Y-%m-%d')
                            recordjson = {
                                "paymentDate": parsed_date,
                                "OrderDate": parsed_date,
                                "reference_no": csv_pr["Campaign ID"],
                                "OrderId": "Ads Cost",
                                "OrderItemID": csv_pr["Campaign ID"],
                                "type": "Meesho",
                                "transaction_id": trasactionID[deduction_key],
                                "TotalMarketplaceFee": total_ads_cost,
                                "SettlementValue": total_ads_cost,
                                "sellerId": sellerId,
                                "created_by": userid,
                                "extra_details": csv_pr,
                                "UniqueId": UniqueId  # Optional, for debugging
                            }
                            if UniqueId not in data_payment_json:
                                data_payment.append(recordjson)
                                data_payment_json[UniqueId] = len(data_payment) - 1
                                NetStettelment[trasactionID[deduction_key]] = NetStettelment.get(trasactionID[deduction_key], 0) + total_ads_cost
                            else:
                                data_payment.append(recordjson)
                                NetStettelment[trasactionID[deduction_key]] = NetStettelment.get(trasactionID[deduction_key], 0) + total_ads_cost
                else:
                    parsed_date = ''        

        if NetStettelment:
            for nkey, value in NetStettelment.items():
                # cursor.execute("DELETE FROM payments_process WHERE transaction_id=%s", (nkey,))
                pass

        # Optimize: Bulk fetch existing OrderIds
        # all_order_ids = [rec["OrderId"] for rec in dataSale]
        # if all_order_ids:
        #     format_strings = ','.join(['%s'] * len(all_order_ids))
        #     cursor = db_conn.cursor()
        #     cursor.execute(f"SELECT OrderId FROM sales WHERE OrderId IN ({format_strings})", tuple(all_order_ids))
        #     existing_ids = set(row[0] for row in cursor.fetchall())
        # else:
        #     existing_ids = set()
        # # Insert only new records or update if duplicate
        # for rec in dataSale:
        #     columns = ', '.join(rec.keys())
        #     placeholders = ', '.join(['%s'] * len(rec))
        #     # Don't update PKs (OrderId, OrderItemID, reference_no)
        #     update_fields = ', '.join([f"{k}=VALUES({k})" for k in rec.keys() if k not in ['OrderId', 'OrderItemID', 'reference_no']])
        #     sql = f"INSERT INTO sales ({columns}) VALUES ({placeholders}) ON DUPLICATE KEY UPDATE {update_fields}"
        #     while True:
        #         try:
        #             db_conn = pymysql.connect(host="3.6.244.157", user="root", password="evanik@2019", database=f"invento_{userid}")
        #             cursor = db_conn.cursor()
        #             cursor.execute(sql, list(rec.values()))
        #             break
        #         except:
        #             continue
                
        # if dataSale:
        #     columns = ', '.join(dataSale[0].keys())
        #     placeholders = ', '.join(['%s'] * len(dataSale[0]))
        #     update_fields = ', '.join([f"{k}=VALUES({k})" for k in dataSale[0].keys() if k not in ['OrderId', 'OrderItemID', 'reference_no']])
            
        #     sql = f"INSERT INTO sales ({columns}) VALUES ({placeholders}) ON DUPLICATE KEY UPDATE {update_fields}"
            
        #     values = [list(row.values()) for row in dataSale]
        #     cursor.executemany(sql, values)
        #     columns = ', '.join(dataSale[0].keys())
        #     placeholders = ', '.join(['%s'] * len(dataSale[0]))
        #     update_fields = ', '.join([f"{k}=VALUES({k})" for k in dataSale[0].keys() if k not in ['OrderId', 'OrderItemID', 'reference_no']])

        #     sql = f"INSERT INTO sales ({columns}) VALUES ({placeholders}) ON DUPLICATE KEY UPDATE {update_fields}"
        #     count_datasale=0
        #     batch_values = []

        #     for row in dataSale:
        #         count_datasale += 1
        #         print("count_datasale:", count_datasale)
        #         batch_values.append(list(row.values()))

        #     try:
        #         cursor.executemany(sql, batch_values)   # ✅ Bulk insert
        #         db_conn.commit()                          # ✅ Single commit
        #         print("All records inserted successfully")
        #     except pymysql.err.OperationalError as e:
        #         print("DB Error:", e)
        #         db_conn.rollback()
        #     finally:
        #         cursor.close()
        #         db_conn.close()
                        

        if data_payment:
            # process_payments(data_payment, userid)   

            try:
                # Delete old payments from MongoDB for each NEFT transaction
                for key, value in NEFTLIST.items():
                    try:
                        Paymentcollection.delete_many({
                            'transaction_id': value,
                            'sellerId': sellerId
                        })
                        Paymentcollection.delete_many({
                            'transaction_id': value.replace("/", " "),
                            'sellerId': sellerId
                        })
                        Paymentcollection.delete_many({
                            'transaction_id': value +' '+ "00:00:00",
                            'sellerId': sellerId
                        })
                    except Exception as e:
                        print(f"Error deleting from MongoDB: {e}")

                # Prepare bulk operations for payments collection
                payment_ops = []
                sales_ops = []
                count = 0
                for val in data_payment:
                    count += 1
                    print("count: ", count)
                    # Prepare channel details
                    sellerId_val = val.get('sellerId')
                    if not sellerId_val or sellerId_val not in channelInfo:
                        continue  # skip if channel info is missing
                    channelDetails = {
                        'channel_id': channelInfo[sellerId_val]['channel_id'],
                        'channel_name': channelInfo[sellerId_val]['channel_name'],
                        'sellerId': channelInfo[sellerId_val]['sellerId'],
                        'display_name': channelInfo[sellerId_val]['display_name'],
                        'mobile_number': channelInfo[sellerId_val]['mobile_number'],
                        'emailId': channelInfo[sellerId_val]['emailId'],
                        'pincode': channelInfo[sellerId_val]['pincode'],
                    }
                    try:
                        extra_details = json.loads(val['extra_details']) if isinstance(val['extra_details'], str) else val['extra_details']
                    except Exception:
                        extra_details = {}
                    unserializedData = {}
                    ji = 0
                    for k, v in extra_details.items():
                        newKey = f"unknown_{ji}" if not k else k
                        unserializedData[newKey] = v
                        ji += 1 if not k else 0

                    Neworder = {
                        'channels': channelDetails,
                        'SettlementValue': float(val.get('SettlementValue', 0)),
                        'OrderItemID': val.get('OrderItemID'),
                        'transaction_id': val.get('transaction_id'),
                        'reference_no': val.get('reference_no'),
                        'OrderId': val.get('OrderId'),
                        'Commission': float(val.get('Commission', 0)),
                        'CommissionRate': val.get('CommissionRate', 0),
                        'FeeDiscount': float(val.get('FeeDiscount', 0)),
                        'OrderTotal': float(val.get('OrderTotal', 0)),
                        'PaymentFee': float(val.get('PaymentFee', 0)),
                        'PaymentRate': 0,
                        'PickAndPackFee': float(val.get('PickAndPackFee', 0)),
                        'ProtectionFund': float(val.get('ProtectionFund', 0)),
                        'ReversePaymentFee': 0,
                        'ReverseShippingFee': float(val.get('ReverseShippingFee', 0)),
                        'ServiceTax': float(val.get('ServiceTax', 0)),
                        'ShippingFee': float(val.get('ShippingFee', 0)),
                        'TotalMarketplaceFee': float(val.get('TotalMarketplaceFee', 0)),
                        'date': val.get('date'),
                        'extra_1': unserializedData,
                        'fixed_fee': float(val.get('fixed_fee', 0)),
                        'invoice_number': val.get('invoice_number', ''),
                        'orderCount': '',
                        'payment_date': val.get('paymentDate'),
                        'sellerId': val.get('sellerId'),
                        'shippingFeeReversal': '0',
                        'skucode': val.get('SKUCode'),
                        'tcs': float(val.get('tcs', 0)),
                        'tds': float(val.get('tds', 0)),
                        'tcs_igst': float(val.get('tcs_igst', 0)),
                        'total_items': val.get('total_items', 1),
                        'type': val.get('type', 'Meesho'),
                        'whid': None,
                        'sale_status':val.get('sale_status', '0')
                    }
                    # Always upsert every record, even if transaction_id is DISBURSEMENT_CREATED
                    filter_ = {
                        'OrderId': val.get('OrderId'),
                        'transaction_id': val.get('transaction_id'),
                        'OrderItemID': val.get('OrderItemID'),
                    }
                    
                    try:
                        payment_ops.append(pymongo.UpdateOne(filter_, {'$set': Neworder}, upsert=True))
                        print(len(payment_ops))
                    except:
                        pass
                    # Only update sales for Order Payments (not Ads Cost)
                    if val.get('OrderId') != 'Ads Cost':
                        SalesPayment = {
                            'date': val.get('date'),
                            'payments_date': val.get('paymentDate'),
                            'sellerId': val.get('sellerId'),
                            'transactionId': val.get('transaction_id'),
                            'OrderId': val.get('OrderId'),
                            'OrderItemID': val.get('OrderItemID'),
                            'skucode': val.get('SKUCode'),
                            'marketPlaceFees': val.get('TotalMarketplaceFee'),
                            'settelementValue': round(float(val.get('SettlementValue', 0)), 2),
                            'commission': val.get('Commission', 0),
                            'serviceTax': 0,
                            'shippingFee': 0,
                            'fixed_fee': val.get('fixed_fee', 0),
                            'tcs': val.get('tcs', 0),
                            'tds': val.get('tds', 0),
                            'ProtectionFund': val.get('ProtectionFund', 0),
                            'extra_1': unserializedData,
                        }
                        filter_sales = {
                            'OrderItemID': val.get('OrderItemID'),
                            'payments': {'$type': 'array'}
                        }
                        # Remove old payments and add new payment to sales collection
                        sales_ops.append(pymongo.UpdateOne(
                            filter_sales,
                            {
                                '$set': {'payment_status': 'Paid'},
                                '$pull': {
                                    'payments': {
                                        'transactionId': val.get('transaction_id'),
                                        'OrderItemID': val.get('OrderItemID')
                                    }
                                }
                            }
                        ))
                        
                        sales_ops.append(pymongo.UpdateOne(
                            filter_sales,
                            {
                                '$set': {'payment_status': 'Paid'},
                                '$pull': {
                                    'payments': {
                                        'transactionId': str(val.get('transaction_id', '')).replace("/", " "),
                                        'OrderItemID': val.get('OrderItemID')
                                    }
                                }
                            }
                        ))
                        sales_ops.append(pymongo.UpdateOne(
                            filter_sales,
                            {
                                '$set': {'payment_status': 'Paid'},
                                '$pull': {
                                    'payments': {
                                        'transactionId': str(val.get('transaction_id', '')) + ' ' + '00:00:00',
                                        'OrderItemID': val.get('OrderItemID')
                                    }
                                }
                            }
                        ))
                        sales_ops.append(pymongo.UpdateOne(
                            filter_sales,
                            {
                                '$set': {'payment_status': 'Paid'},
                                '$addToSet': {'payments': SalesPayment}
                            }
                        ))
                        sales_ops.append(pymongo.UpdateOne(
                            filter_sales,
                            {
                                '$pull': {
                                    'payments': {
                                        'transactionId': 'DISBURSEMENT_CREATED',
                                        'OrderItemID': val.get('OrderItemID')
                                    }
                                }
                            }
                        ))
                # Execute bulk operations
                if payment_ops:
                    Paymentcollection.bulk_write(payment_ops, ordered=False)
                    print("Insertion in mongo completed------------------------------------")
                if sales_ops:
                    Salescollection.bulk_write(sales_ops, ordered=False)
                    print("Insertion in sales completed----------------------------------------------------")
            except Exception as e:
                print(f"Error: {e}")



def data(userid, sl_id, startdate, enddate, path, session):
    results = meesho_payment_cron_main(userid, sl_id, startdate, enddate, session)
    download_url = []
    extracted_files = []
    suplierid = None
    for url_list, supplier_id in results:
        suplierid = supplier_id
        for x in url_list:
            zip_file_path = fr"{path}\{userid}_{sl_id}_{suplierid}_meesho_{date.today()}.zip"
            response = requests.get(x)
            content = response.content
            with open(zip_file_path, 'wb') as file:
                file.write(content)
            with zipfile.ZipFile(zip_file_path, 'r') as zip_ref:
                for member in zip_ref.namelist():
                    if member.endswith('.xlsx'):
                        source = zip_ref.open(member)
                        target_path = os.path.join(path, os.path.basename(member))
                        with open(target_path, "wb") as target:
                            target.write(source.read())
                        extracted_files.append(target_path)
            download_url.append(x)
    return suplierid, extracted_files


def one_meesho_payment_excel(session, suplierid, sl_id, startdate, enddate):
    start_date = (pd.to_datetime(startdate) - timedelta(days=1)).strftime("%Y-%m-%d")

    headers = {
        'Host': 'supplier.meesho.com',
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36',
        'Accept': 'application/json, text/plain, */*',
        'Accept-Language': 'en-US,en;q=0.9',
        'Accept-Encoding': 'gzip, deflate, br, zstd',
        'client-version': 'v1',
        'client-package-version': '3.2.2',
        'client-type': 'd-web',
        'Content-Type': 'application/json;charset=UTF-8',
        'identifier': sl_id,
        'browser-id': 'NzcgKyAyMzMgKyAxaGN1MDFoY3N3bw==',
        'Origin': 'https://supplier.meesho.com',
        'Referer': f'https://supplier.meesho.com/panel/v3/new/payouts/{sl_id}/payments',
        'Alt-Used': 'supplier.meesho.com',
        'Connection': 'keep-alive',
        'Sec-Fetch-Dest': 'empty',
        'Sec-Fetch-Mode': 'cors',
        'Sec-Fetch-Site': 'same-origin',
        'Priority': 'u=0',
        'Pragma': 'no-cache',
        'Cache-Control': 'no-cache'
    }

    url = "https://supplier.meesho.com/payoutsapi/api/payments/v2/payments-excel/create"
    payload = {
        "supplier_identifier": sl_id,
        "supplier_id": suplierid,
        "data": [{
            "payment_status": "COMPLETED",
            "file_type": "SP_ORDER_ADS_REFERRAL_PAYMENT_FILE",
            "start_date": f"{start_date}T18:30:00.000Z",
            "end_date": f"{enddate}T18:29:59.000Z"
        }]
    }

    resp = rate_limited_request(session, url, method='POST', json=payload, headers=headers)
    response_data = resp.json()
        
    url = []
    for i in response_data:
        try:
            jobid = i['jobId']
        except Exception as e:
            if e.args[0] =="string indices must be integers, not 'str'":
                return ''
    while True:
        url1 = "https://supplier.meesho.com/payoutsapi/api/payments/payments-excel/history"
        payload1 = {
            "supplier_identifier": sl_id,
            "supplier_id": suplierid
        }
        
        response = rate_limited_request(session, url1, method='POST', json=payload1, headers=headers)
        history_data = response.json()
            
        for ind, response_dict in enumerate(history_data):
            finalindex = ind
            break
            
        status = history_data[finalindex]['status']
        jobId = history_data[finalindex]['jobId']
        
        if status == 'COMPLETED' and jobId == jobid:
            file = history_data[finalindex]['filePath']
            url.append(file)
            break
            
        if status in ['REGISTERED', 'IN_PROGRESS'] and jobid == jobId:
            time.sleep(5)
            continue
            
    return url

def meesho_payment_cron_main(userid, sl_id, startdate, enddate, session):
    suplierids = meesho_tax_login(session, userid, sl_id)
    if not suplierids:
        raise Exception("Failed to get supplier ID")
    for suplierid in suplierids:
        supplier_id = suplierid
        identifier = suplierid
        # Date handling
        if startdate:
            start_month = datetime.strptime(startdate, '%Y-%m-%d').month
            start_year = datetime.strptime(startdate, '%Y-%m-%d').year
        else:
            today = datetime.today()
            start_month = (today.replace(day=1) - pd.DateOffset(months=1)).month
            start_year = (today.replace(day=1) - pd.DateOffset(months=1)).year
            start_date = (today.replace(day=1) - pd.DateOffset(months=1)).strftime('%Y-%m-%d')


        body = json.dumps({"identifier": sl_id, "supplier_identifier": sl_id})
        res = session.post(
            'https://supplier.meesho.com/payoutsapi/api/supplier/warehouse-supplier-mapping',
            data=body,
            verify=False
        )
        wresponse_data = res.json()
        
        results = []
        start_date = (pd.to_datetime(startdate) - timedelta(days=1)).strftime("%Y-%m-%d")

        headers = {
            'Host': 'supplier.meesho.com',
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36',
            'Accept': 'application/json, text/plain, */*',
            'Accept-Language': 'en-US,en;q=0.9',
            'Accept-Encoding': 'gzip, deflate, br, zstd',
            'client-version': 'v1',
            'client-package-version': '3.2.2',
            'client-type': 'd-web',
            'Content-Type': 'application/json;charset=UTF-8',
            'identifier': sl_id,
            'browser-id': 'NzcgKyAyMzMgKyAxaGN1MDFoY3N3bw==',
            'Origin': 'https://supplier.meesho.com',
            'Referer': f'https://supplier.meesho.com/panel/v3/new/payouts/{sl_id}/payments',
            'Alt-Used': 'supplier.meesho.com',
            'Connection': 'keep-alive',
            'Sec-Fetch-Dest': 'empty',
            'Sec-Fetch-Mode': 'cors',
            'Sec-Fetch-Site': 'same-origin',
            'Priority': 'u=0',
            'Pragma': 'no-cache',
            'Cache-Control': 'no-cache'
        }
        url_list = []
        url = "https://supplier.meesho.com/payoutsapi/api/payments/v2/payments-excel/create"
        payload = {
            "supplier_identifier": sl_id,
            "supplier_id": suplierid,
            "data": [{
                "payment_status": "COMPLETED",
                "file_type": "SP_ORDER_ADS_REFERRAL_PAYMENT_FILE",
                "start_date": f"{start_date}T18:30:00.000Z",
                "end_date": f"{enddate}T18:29:59.000Z"
            }]
        }
        
        try:
            resp = session.post(url, json=payload, headers=headers)
            response_data = resp.json()
            try:
                if response_data['message'] == "User does not have the permission for identifier. Invalid identifier.":
                    continue
                else:
                    pass
            except:
                pass
        except Exception as e:
            logging.error(f"Error in create payment-excel: {e}")
            return ''
        
        try:
            for i in response_data:
                jobid = i['jobId']
        except Exception as e:
            logging.error(f"Error parsing jobId from response: {e}")
            return ''
        while True:
        # Poll for file completion, handle 500 errors gracefully
            url1 = "https://supplier.meesho.com/payoutsapi/api/payments/payments-excel/history"
            payload1 = {
                "supplier_identifier": sl_id,
                "supplier_id": suplierid
            }
            try:
                response = session.post(url1, json=payload1, headers=headers)
                if response.status_code == 500:
                    return ''
                history_data = response.json()
            except Exception as e:
                return ''
            if not history_data:
                return ''
            try:
                for ind, response_dict in enumerate(history_data):
                    finalindex = ind
                    break
                status = history_data[finalindex]['status']
                jobId = history_data[finalindex]['jobId']
            except Exception as e:
                logging.error(f"Error parsing status/jobId from history_data: {e}")
                return ''
            if status == 'COMPLETED' and jobId == jobid:
                file = history_data[finalindex]['filePath']
                url_list.append(file)
                results.append((url_list, suplierid))
                break
            if status in ['REGISTERED', 'IN_PROGRESS'] and jobid == jobId:
                time.sleep(5)
                continue
        if len(wresponse_data) != 0:
            try:
                if wresponse_data['message']!="User does not have the permission for identifier":
                    pass
            except:
                pass
                for wval in wresponse_data:
                    gst_body = json.dumps({
                        "months": [str(start_month)],
                        "supplierId": supplier_id,
                        "supplier_id": supplier_id,
                        "identifier": identifier,
                        "year": start_year,
                        "isNonGSTSupplier": False,
                        "child_supplier_id": wval.get('child_supplier_id'),
                        "child_supplier_identifier": wval.get('child_supplier_identifier')
                    })
                    # Re-login for each child_supplier_id to avoid session issues
                    new_session = requests.session()
                    meesho_tax_login(new_session, userid, sl_id)
                    start_date = (pd.to_datetime(startdate) - timedelta(days=1)).strftime("%Y-%m-%d")

                    
                        
                    max_retries = 3
                    for attempt in range(max_retries):
                        url = meesho_payment_excel(
                            new_session,
                            supplier_id,
                            json.loads(gst_body)['child_supplier_id'],
                            json.loads(gst_body)['child_supplier_identifier'],
                            sl_id,  
                            startdate,
                            enddate
                        )
                        if url != '':
                            results.append((url, suplierid))
                            break
                        else:
                            if attempt < max_retries - 1:
                                logging.warning(f"Retrying child_supplier_id {wval.get('child_supplier_id')} (attempt {attempt+2}/{max_retries}) after 500 error...")
                                time.sleep(5)
                            else:
                                logging.error(f"Giving up on child_supplier_id {wval.get('child_supplier_id')} after {max_retries} attempts due to repeated 500 errors.")
        else:
            url = one_meesho_payment_excel(session, suplierid, sl_id, startdate, enddate)
            if url != '':
                results.append((url, suplierid))
                break
            else:
                if attempt < max_retries - 1:
                    logging.warning(f"Retrying child_supplier_id {wval.get('child_supplier_id')} (attempt {attempt+2}/{max_retries}) after 500 error...")
                    time.sleep(5)
                else:
                    logging.error(f"Giving up on child_supplier_id {wval.get('child_supplier_id')} after {max_retries} attempts due to repeated 500 errors.")
    return results

def meesho_tax_login(session, userid, sl_id):
    try:
        # response = rate_limited_request(session, f"http://flask.evanik.com/anuj/api/get_channel_list/userid/{userid}")
        channel_q = f"""select user_name, user_password, id, type, sellerId  from invento_{userid}.channels"""
        while True: 
            try:
                con = pymysql.connect(host="3.6.244.157", user="root", password="evanik@2019")
                cur = con.cursor()
                break
            except:
                continue
        df = pd.read_sql_query(channel_q, con)

        # response = requests.get(
        #             url=f"http://flask.evanik.com/anuj/api/get_channel_list/userid/{userid}"
        #         )
        #     for channel in response.json()["userlist"][f"{userid}"]:
        # try:
        for idf, channel in  df.iterrows():
        # for channel in response.json()['userlist'][f'{userid}']:
            print("""""enetert in new____________meeswhoi_paymentsssssssssw""")
            if str(channel['type']).strip().lower() == "meesho" and str(channel['sellerId']).strip().lower() == f"{sl_id}":
                username = channel['user_name'].strip()
                password = channel['user_password']

                session.headers['Host'] = 'supplier.meesho.com'
                session.headers['user-agent'] = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36'
                session.headers['Accept'] = 'application/json, text/plain, */*'
                session.headers['Accept-Language'] = 'en-US,en;q=0.5'
                session.headers['Accept-Encoding'] = 'gzip, deflate, br, zstd'
                session.headers['client-version'] = 'v1'
                session.headers['client-type'] = 'd-web'
                session.headers['Content-Type'] = 'application/json;charset=UTF-8'
                session.headers['browser-id'] = 'NzcgKyAyMzMgKyAxaGN1MDFoY3N3bw=='
                session.headers['Origin'] = 'https://supplier.meesho.com'
                session.headers['Alt-Used'] = 'supplier.meesho.com'
                session.headers['Connection'] = 'keep-alive'
                session.headers['Referer'] = 'https://supplier.meesho.com/panel/v3/new/root/login'
                session.headers['Sec-Fetch-Dest'] = 'empty'
                session.headers['Sec-Fetch-Mode'] = 'cors'
                session.headers['Sec-Fetch-Site'] = 'same-origin'
                session.headers['Priority'] = 'u=0'
                session.headers['Pragma'] = 'no-cache'
                session.headers['Cache-Control'] = 'no-cache'

                import re
                d = re.search(r"[0-9]{10}", username)
                if d is not None and not str(username).__contains__("@"):
                    tt = "phone_number"
                else:
                    tt = "email"
                if tt == "phone_number":
                    payload = json.dumps( {"password": f"{password}", "device_id": f"{username}", "instance": "Iwa7dmjFkWF_-nfw6bV47",
                        f"{tt}": f"{username}"})
                    payload = json.loads(payload)

                    url = f'https://supplier.meesho.com/v3/api/user/v2-login'
                    
                    try:
                        res = session.post(url, json=payload)
                        datas = res.json()
                    except Exception as e:
                        return "Ip Block", e, "", "", ""
                    print(datas)
                else:
                    login_body = {
                        "password": password,
                        "device_id": username.split('@')[0].strip(),
                        "instance": username.split('@')[0].strip(),
                        "email": username,
                    }
                    session.headers["identifier"] = "login"

                    url = f'https://supplier.meesho.com/v3/api/user/v2-login'
                    
                    # try:
                    #     res = session.post(url, json=payload)
                    #     datas = res.json()
                    # except Exception as e:
                    #     return "Ip Block", e, "", "", ""
                    login_response = session.post(
                        url, json=login_body, verify=False
                    )
            
                if session.cookies.get_dict():
                    url2 = f"https://supplier.meesho.com/v3/api/supplier/fetch-registration-status"
                    url2 = f"https://supplier.meesho.com/growthapi/api/registration/fetch-registration-status"
                    resp = rate_limited_request(session, url2, method='POST', data=[])
                    data2 = resp.json()
                    print("data2: ", data2)
                    sellerId = data2['decodedToken']['supplier_identifiers'][0]
                    print(sellerId)
                    my_url = f"https://supplier.meesho.com/growthapi/api/supplier/getUser"
                    payload = json.dumps({})
                    session.headers['accept'] = 'application/json, text/plain, */*'
                    session.headers['identifier'] = f'{sellerId}'
                    response = rate_limited_request(session, my_url, method='POST', data=payload)
                    suplierids = [i['supplier_id'] for i in response.json()['suppliers']]
                    
                    print(suplierids)
                    # phn_number = response.json()['mobile_number']
                    # print(phn_number)
                    return suplierids
                        
    except Exception as e:
        logging.error(f"Error in meesho_tax_login: {str(e)}")
        return None

def meesho_payment_excel(session, suplierid, child_supplier_id, child_supplier_identifier, sl_id, startdate, enddate):
    start_date = (pd.to_datetime(startdate) - timedelta(days=1)).strftime("%Y-%m-%d")

    headers = {
        'Host': 'supplier.meesho.com',
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36',
        'Accept': 'application/json, text/plain, */*',
        'Accept-Language': 'en-US,en;q=0.9',
        'Accept-Encoding': 'gzip, deflate, br, zstd',
        'client-version': 'v1',
        'client-package-version': '3.2.2',
        'client-type': 'd-web',
        'Content-Type': 'application/json;charset=UTF-8',
        'identifier': sl_id,
        'browser-id': 'NzcgKyAyMzMgKyAxaGN1MDFoY3N3bw==',
        'Origin': 'https://supplier.meesho.com',
        'Referer': f'https://supplier.meesho.com/panel/v3/new/payouts/{sl_id}/payments',
        'Alt-Used': 'supplier.meesho.com',
        'Connection': 'keep-alive',
        'Sec-Fetch-Dest': 'empty',
        'Sec-Fetch-Mode': 'cors',
        'Sec-Fetch-Site': 'same-origin',
        'Priority': 'u=0',
        'Pragma': 'no-cache',
        'Cache-Control': 'no-cache'
    }

    url = "https://supplier.meesho.com/payoutsapi/api/payments/v2/payments-excel/create"
    payload = {
        "supplier_identifier": sl_id,
        "supplier_id": suplierid,
        "data": [{
            "payment_status": "COMPLETED",
            "file_type": "SP_ORDER_ADS_REFERRAL_PAYMENT_FILE",
            "start_date": f"{start_date}T18:30:00.000Z",
            "end_date": f"{enddate}T18:29:59.000Z"
        }],
        'child_supplier_id': child_supplier_id,
        'child_supplier_identifier': child_supplier_identifier,
    }

    try:
        resp = session.post(url, json=payload, headers=headers)
        response_data = resp.json()
    except Exception as e:
        logging.error(f"Error in create payment-excel: {e}")
        return ''
    
    url_list = []
    try:
        for i in response_data:
            jobid = i['jobId']
    except Exception as e:
        logging.error(f"Error parsing jobId from response: {e}")
        return ''
    
    # Poll for file completion, handle 500 errors gracefully
    while True:
        url1 = "https://supplier.meesho.com/payoutsapi/api/payments/payments-excel/history"
        payload1 = {
            "supplier_identifier": sl_id,
            "supplier_id": suplierid,
            'child_supplier_id': child_supplier_id,
            'child_supplier_identifier': child_supplier_identifier,
        }
        try:
            response = session.post(url1, json=payload1, headers=headers)
            if response.status_code == 500:
                logging.error(f"500 Server Error for child_supplier_id {child_supplier_id}, skipping this warehouse.")
                return ''
            history_data = response.json()
        except Exception as e:
            logging.error(f"Exception in payments-excel/history for child_supplier_id {child_supplier_id}: {e}")
            return ''
        if not history_data:
            logging.error(f"Empty history_data for child_supplier_id {child_supplier_id}")
            return ''
        try:
            for ind, response_dict in enumerate(history_data):
                finalindex = ind
                break
            status = history_data[finalindex]['status']
            jobId = history_data[finalindex]['jobId']
        except Exception as e:
            logging.error(f"Error parsing status/jobId from history_data: {e}")
            return ''
        if status == 'COMPLETED' and jobId == jobid:
            file = history_data[finalindex]['filePath']
            url_list.append(file)
            break
        if status in ['REGISTERED', 'IN_PROGRESS'] and jobid == jobId:
            time.sleep(5)
            continue
        # If status is FAILED or any other, skip this warehouse
        if status == 'FAILED':
            logging.error(f"Job FAILED for child_supplier_id {child_supplier_id}, skipping.")
            return ''
    return url_list

def process_single_user(userid, sl_id, ChannelID, startdate, enddate):
    try:
        start_time = time.time()
        logging.info(f"Starting processing for user {userid}")
        
        # Process payments
        path = r'H:\DRIVE\my_all_projects\meesho_sales_return\MEESHO_PAYMENT\meesho_payment_file'
        session = requests.session()
        suplierid, extracted_files = data(userid, sl_id, startdate, enddate, path, session)
        
        for filepath in extracted_files:
            while True:
                try:
                    db_conn = pymysql.connect(host="3.6.244.157", user="root", password="evanik@2019", database=f"invento_{userid}")
                    break
                except:
                    continue
            mongo_uri = "mongodb://43.205.77.189:27017/?directConnection=true&serverSelectionTimeoutMS=2000&appName=mongosh+2.3.7"
            mongoclient = pymongo.MongoClient(mongo_uri)
            file_name = filepath.split('\\')[-1]
            cron = get_meesho_payment(mongoclient, userid, ChannelID, file_name, sl_id, db_conn)
            
            if cron == "error":
                raise Exception(f"Error processing file {file_name}")
                
        end_time = time.time()
        processing_time = end_time - start_time
        
        return {
            'userid': userid,
            'sl_id': sl_id,
            'ChannelID': ChannelID,
            'status': 'success',
            'processing_time': processing_time,
            'error': None
        }
        
    except Exception as e:
        logging.error(f"Error processing user {userid}: {str(e)}")
        return {
            'userid': userid,
            'sl_id': sl_id,
            'ChannelID': ChannelID,
            'status': 'failed',
            'processing_time': time.time() - start_time,
            'error': str(e)
        }

def generate_report(results, output_file=r'H:\DRIVE\my_all_projects\meesho_sales_return\MEESHO_PAYMENT\meesho_payment_report_daily.xlsx'):
    # Create DataFrame from results
    df = pd.DataFrame(results)
    
    # Format the data
    df['processing_time'] = df['processing_time'].round(2)
    
    # Add timestamp to filename
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_file = fr'H:\DRIVE\my_all_projects\meesho_sales_return\MEESHO_PAYMENT\meesho_payment_report_daily_{timestamp}.xlsx'
    
    # Create Excel writer
    with pd.ExcelWriter(output_file, engine='openpyxl') as writer:
        # Main Results Sheet
        df_main = df.copy()
        df_main = df_main.rename(columns={
            'userid': 'User ID',
            'sl_id': 'Seller ID',
            'ChannelID': 'Channel ID',
            'status': 'Status',
            'error': 'Error Message',
            'processing_time': 'Processing Time (seconds)'
        })
        df_main.to_excel(writer, sheet_name='All Results', index=False)
        
        # Success Summary Sheet
        success_df = df[df['status'] == 'success'].copy()
        success_df = success_df.rename(columns={
            'userid': 'User ID',
            'sl_id': 'Seller ID',
            'ChannelID': 'Channel ID',
            'processing_time': 'Processing Time (seconds)'
        })
        success_df = success_df.drop('error', axis=1)
        success_df.to_excel(writer, sheet_name='Successful Users', index=False)
        
        # Failed Users Sheet with Detailed Analysis
        failed_df = df[df['status'] == 'failed'].copy()
        if not failed_df.empty:
            failed_df = failed_df.rename(columns={
                'userid': 'User ID',
                'sl_id': 'Seller ID',
                'ChannelID': 'Channel ID',
                'error': 'Error Message',
                'processing_time': 'Processing Time (seconds)'
            })
            failed_df = failed_df.sort_values('Error Message')
            failed_df.to_excel(writer, sheet_name='Failed Users', index=False)
            
            # Error Analysis Sheet
            error_counts = failed_df['Error Message'].value_counts()
            error_analysis = pd.DataFrame({
                'Error Type': error_counts.index,
                'Count': error_counts.values,
                'Percentage': (error_counts.values / len(failed_df) * 100).round(2)
            })
            error_analysis.to_excel(writer, sheet_name='Error Analysis', index=False)
        
        # Summary Statistics Sheet
        summary = {
            'Total Users Processed': len(df),
            'Successful Users': len(success_df),
            'Failed Users': len(failed_df),
            'Success Rate': f"{(len(success_df) / len(df) * 100):.2f}%",
            'Average Processing Time': f"{df['processing_time'].mean():.2f} seconds",
            'Min Processing Time': f"{df['processing_time'].min():.2f} seconds",
            'Max Processing Time': f"{df['processing_time'].max():.2f} seconds",
            'Report Generated At': datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }
        
        # Add error categories if there are failures
        if not failed_df.empty:
            error_categories = {
                'Connection Errors': len(failed_df[failed_df['Error Message'].str.contains('connection|timeout|network', case=False, na=False)]),
                'Authentication Errors': len(failed_df[failed_df['Error Message'].str.contains('auth|login|password|credential', case=False, na=False)]),
                'Data Processing Errors': len(failed_df[failed_df['Error Message'].str.contains('process|data|format|parse', case=False, na=False)]),
                'API Errors': len(failed_df[failed_df['Error Message'].str.contains('api|request|response', case=False, na=False)]),
                'Other Errors': len(failed_df) - sum([
                    len(failed_df[failed_df['Error Message'].str.contains('connection|timeout|network', case=False, na=False)]),
                    len(failed_df[failed_df['Error Message'].str.contains('auth|login|password|credential', case=False, na=False)]),
                    len(failed_df[failed_df['Error Message'].str.contains('process|data|format|parse', case=False, na=False)]),
                    len(failed_df[failed_df['Error Message'].str.contains('api|request|response', case=False, na=False)])
                ])
            }
            summary.update(error_categories)
        
        pd.DataFrame([summary]).to_excel(writer, sheet_name='Summary', index=False)
    
    logging.info(f"Detailed report generated: {output_file}")
    print(f"\nDetailed report has been generated: {output_file}")
    print("The report contains the following sheets:")
    print("1. All Results - Complete list of all processed users")
    print("2. Successful Users - List of successfully processed users")
    print("3. Failed Users - List of failed users with error messages")
    print("4. Error Analysis - Breakdown of error types and frequencies")
    print("5. Summary - Overall statistics and error categories")
    
    return output_file

def payment_meesho_cron_mainf(user_id=None, channel_id=None):
    query = """
        SELECT id FROM invento.users 
        WHERE exp_date > NOW()
    """   
    while True: 
        try:
            connection = pymysql.connect(host="3.6.244.157", user="root", password="evanik@2019")
            df = pd.read_sql_query(query, connection)
            break
        except Exception as e:
            print("DB connection failed, retrying...", e)
            time.sleep(2)
            continue

    user_results = []
    for idx, row in df.iterrows():
        userid = str(row['id'])
        start = time.time()
        startdate = (datetime.today() - timedelta(days=15)).strftime('%Y-%m-%d')
        enddate =  (datetime.today() - timedelta(days=1)).strftime('%Y-%m-%d')                   

        # startdate = "2025-12-01"
        # enddate =  "2025-12-11"

        try:
            channel_q = f"""select user_name, user_password, id, type, sellerId  from invento_{userid}.channels"""
            while True: 
                try:
                    con = pymysql.connect(host="3.6.244.157", user="root", password="evanik@2019")
                    cur = con.cursor()
                    break
                except:
                    continue
            df = pd.read_sql_query(channel_q, con)
       
            results = []
            for _, row in df.iterrows():
                if str(row["type"]).strip().lower().__contains__("meesho"):
                        result = process_single_user(
                            userid,
                            row['sellerId'],
                            row['id'],
                            startdate,
                            enddate
                        )

                else:
                    continue
                results.append(result)
            user_results.extend(results)      
        except Exception as e:
            logging.error(f"Main process error: {str(e)}")
            logging.error(traceback.format_exc())
            continue

    # Generate report and get the filename
    report_file = generate_report(user_results)
    print(f"\nReport has been generated: {report_file}")
    print("Please check the Excel file for detailed results.")
                    
        

if __name__ == "__main__":
    print("hi")
    payment_meesho_cron_mainf()
    exit()