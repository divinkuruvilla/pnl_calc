#removed Capital check
from flask import Flask, jsonify, render_template, redirect, url_for, request, session, flash
import requests
import paramiko
import numpy as np
import pandas as pd
import numpy as np
from tvDatafeed import TvDatafeed, Interval
from datetime import datetime, timedelta
from dotenv import load_dotenv 
import os 
import re
from bs4 import BeautifulSoup
load_dotenv()
from apscheduler.schedulers.background import BackgroundScheduler
import pytz
from flask import Blueprint, jsonify
import yfinance as yf
import warnings
from websocket._exceptions import WebSocketTimeoutException
from datetime import time as dt_time
import time
import platform   # For cross-platform file locking
import json
import shlex  




import logging  # Add logging imports near top
logging.basicConfig()
logging.getLogger('apscheduler').setLevel(logging.DEBUG)

# Global variables to store JSON data
data_json = []
watchlist_json = []
default_dt = None 
pnl_df = None

# Global variables for SSH connections
ssh_a = None
ssh_b = None
ssh_c = None

# Global variables for job context
directory = None
last_working_date = None

# Global constant for earnings tracking
SENT_TICKERS_FILE = "sent_earnings_tickers.json"

#Function to calculate last working day
def last_working_day(date):
    if date.weekday() == 0:  # Monday
        return date - timedelta(days=3)
    elif date.weekday() == 6:  # Sunday
        return date - timedelta(days=2)
    elif date.weekday() == 5:  # Saturday
        return date - timedelta(days=1)
    else:
        print(date)
        return date

# Function to get the latest last working date
def get_latest_date():
    current_date = datetime.now().date()
    last_work_day = last_working_day(current_date)
    last_work_day_str = last_work_day.strftime('%Y-%m-%d')
    return last_work_day_str


#Connect candidateserver
def connect_to_server_a(host_a, port_a, user_a, pem_file_a):
    """Connect to Server A using the PEM key."""
    ssh_a = paramiko.SSHClient()
    ssh_a.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    key_a = paramiko.RSAKey.from_private_key_file(pem_file_a)
    ssh_a.connect(host_a, port=port_a, username=user_a, pkey=key_a)
    print(f"Successfully connected to Candidateserver")
    return ssh_a

#Connect Estee Server via candidateserver
def connect_to_server_b(ssh_a, host_b, port_b, user_b, password_b):
    """Use Server A to connect to Server B."""
    transport = ssh_a.get_transport()
    dest_addr = (host_b, port_b)
    local_addr = ('127.0.0.1', 22)  # Local address for the proxy
    channel = transport.open_channel("direct-tcpip", dest_addr, local_addr)

    ssh_b = paramiko.SSHClient()
    ssh_b.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    ssh_b.connect(host_b, port=port_b, username=user_b, password=password_b, sock=channel)
    print(f"Successfully connected to New Estee via Candidateserver")
    return ssh_b

#Connect Estee Server via candidateserver
def connect_to_server_c(ssh_a, host_c, port_c, user_b, password_c): 
    """Use Server A to connect to Server B."""
    transport = ssh_a.get_transport()
    dest_addr = (host_c, port_c)
    local_addr = ('127.0.0.1', 22)  # Local address for the proxy
    channel = transport.open_channel("direct-tcpip", dest_addr, local_addr)

    ssh_c = paramiko.SSHClient()
    ssh_c.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    ssh_c.connect(host_c, port=port_c, username=user_b, password=password_c, sock=channel)
    print(f"Successfully connected to Old Estee via Candidateserver")
    return ssh_c

#Search for records containing the keywords in signal*.txt and return all records from delayed*.txt.
#Search for records containing the keywords in signal*.txt and return all records from delayed*.txt.
import re
def search_records(ssh_b, directory, keywords, start_epoch=None, end_epoch=None):
    """
    Robust search_records: handles tab or whitespace separation, prints stderr from ssh,
    and returns: (list_of_records, delayed_results_text)
    """
    print("search_records")
    print(f"Directory: {directory}")

    keywords_pattern = '|'.join(keywords)
    # ✅ ADD TIME FILTERING TO GREP COMMAND
    if start_epoch is not None and end_epoch is not None:
        if end_epoch < start_epoch:
            print(f"⚠️ Invalid epoch range: start({start_epoch}) > end({end_epoch})")
            return [], ""
        print(f"🔍 Filtering signals between epoch {start_epoch} - {end_epoch}")
        command_search_signals = (
            f'find {directory} -type f -name "signal*.txt" -exec grep -H -E "{keywords_pattern}" {{}} + | '
            f'awk -F"[[:space:]]+" \'$2 >= {start_epoch} && $2 <= {end_epoch}\''
        )
    else:
        print(f"🔍 Searching all signals (no time filter)")
        command_search_signals = f'find {directory} -type f -name "signal*.txt" -exec grep -H -E "{keywords_pattern}" {{}} + ;'

    stdin, stdout, stderr = ssh_b.exec_command(command_search_signals)
    raw_out = stdout.read().decode(errors='ignore')
    raw_err = stderr.read().decode(errors='ignore')
    if raw_err:
        print(f"search_records STDERR: {raw_err.strip()[:500]}")
    signal_results = raw_out.splitlines()

    command_search_delayed = f'find {directory} -type f -name "delayed*.txt" -exec cat {{}} +'
    stdin, stdout, stderr = ssh_b.exec_command(command_search_delayed)
    delayed_results = stdout.read().decode(errors='ignore')

    print(f"Raw results: {len(signal_results)} lines")

    df_signals = []
    server_id = 'server_b'

    # Diagnostic: show first line structure (if any)
    if signal_results:
        first_line = signal_results[0]
        if ':' in first_line:
            filename, content = first_line.split(':', 1)
            # accept either tab-separated (simulation) or whitespace-separated (live)
            if '\t' in content:
                parts = [p for p in content.strip().split('\t') if p]
            else:
                parts = re.split(r'\s+', content.strip())
            print("="*80)
            print("🔍 FIRST GREP RESULT ANALYSIS:")
            print(f"Filename: {filename}")
            print(f"Total fields: {len(parts)}")
            print("First 12 fields:")
            for i, val in enumerate(parts[:12]):
                print(f"  parts[{i:2d}] = {val[:120]}")
            print("="*80)

    for idx, line in enumerate(signal_results):
        if ':' not in line:
            continue
        filename, content = line.split(':', 1)

        # robust splitting — same logic used for the diagnostics above
        if '\t' in content:
            parts = [p for p in content.strip().split('\t') if p]
        else:
            parts = re.split(r'\s+', content.strip())

        # minimum expected fields
        if len(parts) < 10:
            # debug first few to see what's wrong
            if idx < 6:
                print(f"⚠️ Line {idx} parsed with {len(parts)} parts -> {parts[:10]}")
            continue

        try:
            # find BUY or SELL token index
            signal_idx = next((i for i, v in enumerate(parts) if v in ('BUY', 'SELL')), None)
            if signal_idx is None:
                continue

            # common indices (adapt if your logs differ) — fallback to scanning
            # typical layout used in your logs: [time, epoch, ..., ticker(6), signal_id(7), BUY/SELL(8), score(9), ... prices at end]
            epoch_idx = 1
            # find ticker heuristically if possible (ticker usually all-caps letters)
            # ✅ FIXED: use column 6 as ticker — live & sim logs share this format
            ticker_idx = 6
            ticker = parts[ticker_idx]
            signal_id_idx = signal_idx - 1 if signal_idx > 0 else signal_idx
            score_idx = signal_idx + 1 if (signal_idx + 1) < len(parts) else None

            # basic index validation
            required = [epoch_idx, ticker_idx, signal_id_idx]
            if score_idx is not None:
                required.append(score_idx)
            if max(required) >= len(parts):
                if idx < 6:
                    print(f"⚠️ Line {idx}: not enough fields for required indices (len={len(parts)})")
                continue

            epoch_time = float(parts[epoch_idx])
            ticker = parts[ticker_idx]
            signal_id = parts[signal_id_idx]
            signal = parts[signal_idx]
            score = float(parts[score_idx]) if score_idx is not None else 0.0

            # filter only score==3 as you did before
            if score != 3.0:
                continue

            # extract bid/ask safely from end: prefer last 3 fields if present
            if len(parts) >= 18:
                bid_price = parts[16]
                ask_price = parts[17]
            else:
                bid_price = parts[-2]
                ask_price = parts[-1]

            bid_top_price = float(bid_price)
            ask_top_price = float(ask_price)
            if bid_top_price > ask_top_price:
                # defensive swap
                bid_top_price, ask_top_price = ask_top_price, bid_top_price

            record = {
                'filename': filename,
                'source_server': server_id,
                'time': parts[0],
                'epoch.time': epoch_time,
                'ticker': ticker,
                'signal_id': signal_id,
                'signal': signal,
                'score': score,
                'bid_top_price': bid_top_price,
                'ask_top_price': ask_top_price
            }
            df_signals.append(record)

            if len(df_signals) <= 4:
                print(f"✅ Record {len(df_signals)} parsed: {ticker} {signal} @ epoch={int(epoch_time)}, bid={bid_top_price}, ask={ask_top_price}")

        except Exception as e:
            if idx < 6:
                print(f"❌ Parse error on line {idx}: {e} | parts_count={len(parts)}")
            continue

    print("\n" + "="*80)
    print("📊 PARSING SUMMARY:")
    print(f"   Total lines from grep: {len(signal_results)}")
    print(f"   Successfully parsed: {len(df_signals)}")
    print(f"   Parse success rate: {len(df_signals)/max(len(signal_results),1)*100:.1f}%")
    print("="*80 + "\n")

    return df_signals, delayed_results

# 📍 ADD THIS NEW FUNCTION after search_records (around line 290)
import shlex

def search_exit_records(ssh, directory, ticker, start_epoch, end_epoch):
    """
    Dedicated exit search - does NOT filter by score.
    Only extracts epoch, ticker, bid, ask prices.
    ✅ FIXED: Handles both tab AND whitespace-separated logs
    """
    import shlex
    
    safe_directory = shlex.quote(directory)
    safe_ticker = shlex.quote(ticker)
    
    # ✅ CORRECTED: Use whitespace splitting, not tab-only
    cmd = (
        f"find {safe_directory} -name 'signal*.txt' -type f -exec "
        f"grep -E '^[0-9]' {{}} + | "  # Only lines starting with timestamp
        f"awk '$2 >= {start_epoch} && $2 <= {end_epoch} && $7 == \"{ticker}\"' "
        f"2>/dev/null"
    )
    
    print(f"   🔍 Exit search command: {cmd[:100]}...")  # Debug log
    
    stdin, stdout, stderr = ssh.exec_command(cmd)
    raw_output = stdout.read().decode(errors='ignore')
    raw_error = stderr.read().decode(errors='ignore')
    
    if raw_error:
        print(f"   ⚠️ Exit search stderr: {raw_error[:200]}")
    
    results = raw_output.strip().splitlines()
    print(f"   📊 Found {len(results)} raw exit lines")
    
    candidates = []
    
    for idx, line in enumerate(results):
        # ✅ ROBUST SPLITTING: Handle both tabs and spaces
        if '\t' in line:
            parts = [p for p in line.strip().split('\t') if p]
        else:
            parts = re.split(r'\s+', line.strip())
        
        if len(parts) < 18:
            if idx < 3:
                print(f"   ⚠️ Exit line {idx}: only {len(parts)} fields")
            continue
        
        try:
            found_epoch = int(float(parts[1]))
            found_ticker = parts[6]
            
            if found_ticker != ticker:
                continue
            
            # ✅ NO SCORE FILTER - accept any score
            bid = float(parts[16])
            ask = float(parts[17])
            
            candidates.append({
                'epoch': found_epoch,
                'ticker': found_ticker,
                'bid': bid,
                'ask': ask,
                'score': float(parts[9]) if len(parts) > 9 else 0.0  # Track score for debugging
            })
            
            if len(candidates) <= 3:
                print(f"   ✅ Exit candidate {len(candidates)}: epoch={found_epoch}, score={parts[9]}, bid={bid}, ask={ask}")
            
        except (IndexError, ValueError) as e:
            if idx < 3:
                print(f"   ⚠️ Parse error line {idx}: {e}")
            continue
    
    print(f"   📊 Total exit candidates parsed: {len(candidates)}")
    return candidates

# Search for all records of signals.txt of a specific ticker to fetch prices
def search_records_price(ssh_b, directory, ticker_name):

    # # # Fetch all records from signal*.txt and extract the 7th column (ticker names) Includes Ignore value
    command_search_ticker = f'find {directory} -type f -name "signal*.txt" -exec grep -H -E "{ticker_name}" {{}} + | awk -F "\\t" \'{{print $7,$15}}\''
    stdin, stdout, stderr = ssh_b.exec_command(command_search_ticker)
    ticker_result = stdout.read().decode().splitlines()


#Search for all records (BUY, SELL, IGNORE) of seleected date and ticker from log file .txt files. This is used to get mid_price to calculate PnL.
def search_records_ticker(ssh_b, directory, ticker):
    print(f"search_records_ticker")
    print(f"Directory name passed from search_records_ticker: {directory}")    
    
    # Modify the command to search for the ticker before 'I I'
    command_search = f'find {directory} -type f -name "signal*.txt" -exec grep -H -E "{ticker}[^I]*(I I|$)" {{}} +'

    stdin, stdout, stderr = ssh_b.exec_command(command_search)
    results = stdout.read().decode()
    # print(f"Result from search_records_ticker: {results}")
    return results

# Apply capital limitations on filtered_df (log file data) and flag signals that could not be funded
def calculate_pnl_row(row):
    """
    Calculate PNL for a single signal row.
    
    Args:
        row: DataFrame row with entry and exit prices
    
    Returns:
        float: PNL value or 0 if calculation not possible
    """
    pred_capitalperqty = 11000 / 3  # Capital per quantity
    trx_cost = 1.8  # Transaction cost in bps
    
    try:
        # Extract values
        bid_at_exit = row.get("bid_top_price_600")
        ask_at_exit = row.get("ask_top_price_600")
        bid_topQprice = row.get("bid_top_price")
        ask_topQprice = row.get("ask_top_price")
        final_signal = str(row.get("final_signal", "")).upper()
        final_score = row.get("final_score", 1)
        exit_available = row.get("exit_data_available", False)
        
        # Convert to float
        bid_at_exit = float(bid_at_exit) if pd.notna(bid_at_exit) else None
        ask_at_exit = float(ask_at_exit) if pd.notna(ask_at_exit) else None
        bid_topQprice = float(bid_topQprice) if pd.notna(bid_topQprice) else None
        ask_topQprice = float(ask_topQprice) if pd.notna(ask_topQprice) else None
        final_score = float(final_score) if pd.notna(final_score) else 1
        
        # Check if exit data is available
        if not exit_available or bid_at_exit is None or ask_at_exit is None:
            return 0.0
        
        # Validate prices
        if (bid_at_exit < 0 or ask_at_exit < 0 or 
            bid_topQprice is None or bid_topQprice < 0 or 
            ask_topQprice is None or ask_topQprice < 0):
            return 0.0
        
        # Determine direction
        if final_signal == "BUY":
            direction = 1
        elif final_signal == "SELL":
            direction = -1
        else:
            return 0.0
        
        # Calculate mid prices
        mid_exit = (bid_at_exit + ask_at_exit) / 2
        mid_entry = (bid_topQprice + ask_topQprice) / 2
        
        # Calculate quantity
        qty = pred_capitalperqty / mid_entry * final_score
        
        # Calculate gross PNL
        price_diff = mid_exit - mid_entry
        gross_pnl = direction * price_diff * qty
        
        # Calculate transaction costs
        transaction_costs = (pred_capitalperqty * 2 * trx_cost / 10000) * final_score
        
        # Net PNL
        pnl = gross_pnl - transaction_costs
        
        return pnl
        
    except Exception as e:
        print(f"⚠️ Error calculating PNL for row: {e}")
        import traceback
        traceback.print_exc()
        return 0.0
    
def aggregate_minute_pnl(date_str):
    """
    Aggregate trade-level PNL into minute-wise summary.
    Called after each minute's trades are written to pnl CSV.
    """
    global pnl_df
    
    output_csv = f"pnl_{date_str}.csv"
    minute_csv = f"minute_pnl_{date_str}.csv"
    
    if not os.path.exists(output_csv):
        print(f"⚠️ No PNL file found: {output_csv}")
        return
    
    try:
        # Read the latest trade-level data
        pnl_df = pd.read_csv(output_csv)
        
        if pnl_df.empty:
            return
        
        # Convert timestamps
        if 'signal.send.time' in pnl_df.columns:
            pnl_df['signal.send.time'] = pd.to_datetime(pnl_df['signal.send.time'])
        if 'signal_minute' in pnl_df.columns:
            pnl_df['signal_minute'] = pd.to_datetime(pnl_df['signal_minute'])
        
        # Only aggregate trades with completed exits
        completed_df = pnl_df[pnl_df['exit_data_available'] == True].copy()
        
        if completed_df.empty:
            print(f"ℹ️ No completed trades yet for aggregation")
            return
        
        # Extract hour and minute from signal_minute
        completed_df['execution_date'] = completed_df['signal_minute'].dt.date
        completed_df['Hour'] = completed_df['signal_minute'].dt.hour
        completed_df['Minute'] = completed_df['signal_minute'].dt.minute
        
        # Aggregate by execution_date, ticker, hour, minute
        agg_df = completed_df.groupby(['execution_date', 'ticker', 'Hour', 'Minute']).agg(
            BT_trades=('pnl', 'count'),  # Number of trades
            BT_signal_qty=('final_score', 'sum'),  # Total quantity
            BT_net_pnl_Rs=('pnl', 'sum'),  # Total PNL in Rs
        ).reset_index()
        
        # ✅ CORRECTED: Calculate BT-net edge (bps)
        # Formula: BT_net_edge_bps = (BT_net_pnl_Rs * 10000) / (pred_capitalperqty * 2 * BT_signal_qty)
        pred_capitalperqty = 11000 / 3
        agg_df['BT_net_edge_bps'] = (
            (agg_df['BT_net_pnl_Rs'] * 10000) / 
            (pred_capitalperqty * 2 * agg_df['BT_signal_qty'])
        )
        
        # Round values for cleaner output
        agg_df['BT_net_pnl_Rs'] = agg_df['BT_net_pnl_Rs'].round(2)
        agg_df['BT_net_edge_bps'] = agg_df['BT_net_edge_bps'].round(2)
        
        # Sort by execution_date, ticker, hour, minute
        agg_df = agg_df.sort_values(['execution_date', 'ticker', 'Hour', 'Minute'])
        
        # Calculate cumulative PNL per ticker
        agg_df['cumulative_pnl'] = agg_df.groupby('ticker')['BT_net_pnl_Rs'].cumsum()
        agg_df['cumulative_pnl'] = agg_df['cumulative_pnl'].round(2)
        
        # ✅ UPDATED: Only keep necessary columns (removed perf_* columns)
        column_order = [
            'execution_date', 'ticker', 'Hour', 'Minute',
            'BT_trades', 'BT_signal_qty', 'BT_net_pnl_Rs', 'BT_net_edge_bps',
            'cumulative_pnl'
        ]
        agg_df = agg_df[column_order]
        
        # Write to minute-wise CSV (overwrite each time with complete aggregation)
        agg_df.to_csv(minute_csv, index=False)
        
        print(f"✅ Minute-wise PNL updated: {minute_csv} ({len(agg_df)} minute-ticker combinations)")
        
    except Exception as e:
        print(f"❌ Error aggregating minute PNL: {e}")
        import traceback
        traceback.print_exc()


#Process all the record received by signal log and show it in columns
def process_records(results, keywords):
    """Process the results and create a DataFrame."""
    print(f"Processing records from log file")
    counts = {keyword: sum(line.upper().count(keyword) for line in results) for keyword in keywords}
    records = []

    # Process the signal results line by line
    if results:
        for line in results:
            # Ensure the line contains the ':' separator
            if ':' in line:
                _, content = line.split(":", 1)  # Extract the content after the ':'
                
                # Check if the content matches any of the keywords
                if any(keyword in content for keyword in keywords):
                    records.append(content.strip())

        df = pd.DataFrame(records, columns=["Content"])
        df['Content_split'] = df['Content'].str.split(' ')
        df['Content_length'] = df['Content_split'].map(len)

        df_filtered = df

        print(f'df_filtered = {df_filtered.head(10)}')
        
        if df_filtered.empty:
            print("No rows matched the expected number of columns.")
            return pd.DataFrame()

        df_filtered = df_filtered['Content_split'].apply(pd.Series)
        
        if df.loc[0,'Content_length'] == 15:
            df_filtered.columns = ['time', 'epoch.time', 'datagen_time', 'datagen_timetaken', 'prediction_time', 
                            'prediction_time_taken', 'ticker', 'signal_id', 'final_signal', 'final_score', 
                            'num_errors', 'num_ignore', 'num_buys', 'num_sells','mid_price']
        elif df.loc[0,'Content_length'] == 14:
            df_filtered.columns = ['time', 'epoch.time', 'datagen_time', 'datagen_timetaken', 'prediction_time', 
                            'prediction_time_taken', 'ticker', 'signal_id', 'final_signal', 'final_score', 
                            'num_errors', 'num_ignore', 'num_buys', 'num_sells']
        elif df.loc[0,'Content_length'] == 16:
            df_filtered.columns = ['time', 'epoch.time', 'datagen_time', 'datagen_timetaken', 'prediction_time', 
                            'prediction_time_taken', 'ticker', 'signal_id', 'final_signal', 'final_score', 
                            'num_errors', 'num_ignore', 'num_buys', 'num_sells','mid_price','model_data']

     
        # Convert epoch time to IST and extract minute
        df_filtered['final_score'] = df_filtered['final_score'].astype(float)
        df_filtered['epoch.time'] = df_filtered['epoch.time'].astype(int)  # Changed from 'epoch_time'
        df_filtered['epoch_time_ist'] = df_filtered['epoch.time'] + 19800
        df_filtered['ts'] = pd.to_datetime(df_filtered['epoch_time_ist'], unit='s')

        # Extract minute from ts
        df_filtered['ts_minute'] = pd.to_datetime(df_filtered['epoch_time_ist'] - df_filtered['ts'].dt.second, unit='s')
        print(f"df_diltered: { df_filtered }")
        df_filtered.to_csv("df_filtered.csv", index=False)
        
    else:
        print(f"No records found containing the keywords {keywords}.")
        return pd.DataFrame()

    return df_filtered
        
def process_dataframe(df_merged):
    print(f"Summarising signals data minute wise ")
    # Signal calculations at 1 minute level
    df_merged = df_merged[df_merged['final_score'] > 0]
    
    # Calculation of aggregated quantity
    b = df_merged.groupby(['ts_minute', 'ticker', 'final_signal']).agg(final_score=('final_score', 'sum')).reset_index()
    
    # b = b[(b['ts'].dt.hour >= 10) & (b['ts'].dt.hour <= 14)] 
    b['qty'] = np.where(b['final_signal'] == 'BUY', b['final_score'], 
                        np.where(b['final_signal'] == 'SELL', -1 * b['final_score'], None))
    
    # Sum up qty such that BUY gets positive attribution and sell gets negative attribution
    b = b.groupby(['ts_minute', 'ticker'])['qty'].sum().reset_index()

    b = b[b['qty'] != 0]    
    b = b.drop_duplicates(subset=['ts_minute', 'ticker'], keep='first').reset_index(drop=True)

    # With the summarised qty for each minute, now take absolute of qty and tag each minute to a net BUY or net SELL
    b['signal_type'] = np.where(b['qty'] > 0, 'BUY', 'SELL')
    b['qty'] = abs(b['qty'])

    # Variable to display checks
    qty_sum = b.groupby('ticker')['qty'].sum()
    signal_count = b.groupby('ticker')['qty'].count()

    display_df = pd.concat([qty_sum, signal_count], axis=1)
    display_df.columns = ['Qty', 'Entry Minutes']

    pd.set_option('display.max_rows', None)  # Show all rows
    print(f"signals data set minute summary: {b}")
    pd.set_option('display.max_rows', 10)  # Show 10 rows
    print(f"Signal data minutes summary: {display_df}")

    return b


#Fetch data from trading view to show price and ticker
def fetch_trading_data(watchlist_ticker):
    print(f"fetch_trading_data for {watchlist_ticker}")
    tv = TvDatafeed(username='ShauryaSrivasta', password='')

    try:
        t1 = tv.get_hist(symbol=watchlist_ticker, exchange='NSE', interval=Interval.in_1_minute, n_bars=10000)
        
        if t1 is None or t1.empty:
            print(f"❌ No data returned from TradingView for {watchlist_ticker}")
            return pd.DataFrame()
            
    except Exception as e:
        print(f"Error occurred: {e}. Retrying in 2 seconds...")
        time.sleep(2)
        try:
            t1 = tv.get_hist(symbol=watchlist_ticker, exchange='NSE', interval=Interval.in_1_minute, n_bars=10000)
            if t1 is None or t1.empty:
                print(f"❌ No data returned from TradingView for {watchlist_ticker} after retry")
                return pd.DataFrame()
        except Exception as e2:
            print(f"❌ Failed again: {e2}")
            return pd.DataFrame()
    
    # ✅ FIX: Reset index to convert datetime index to a column
    t1 = t1.reset_index()
    
    # ✅ FIX: Rename the datetime column to 'ts_minute'
    if 'datetime' in t1.columns:
        t1 = t1.rename(columns={'datetime': 'ts_minute'})
    elif 'index' in t1.columns:
        t1 = t1.rename(columns={'index': 'ts_minute'})
    
    # ✅ FIX: Ensure tz-naive timestamps in Asia/Kolkata timezone
    t1['ts_minute'] = pd.to_datetime(t1['ts_minute'])
    
    # If tz-aware, convert to Asia/Kolkata then remove timezone
    if t1['ts_minute'].dt.tz is not None:
        t1['ts_minute'] = t1['ts_minute'].dt.tz_convert('Asia/Kolkata').dt.tz_localize(None)
    else:
        # If tz-naive, assume it's already in IST
        pass
    
    # Floor to minute (clear seconds)
    t1['ts_minute'] = t1['ts_minute'].dt.floor('T')
    
    # Add ticker column for merging
    t1['ticker'] = watchlist_ticker

    print(f'✅ TradingView data fetched: {len(t1)} rows')
    print(f'Sample ts_minute: {t1["ts_minute"].iloc[0] if len(t1) > 0 else "N/A"}')
    print(f'Sample data:\n{t1.head(3)}')
    
    return t1

#Merge signal_log and trading view data
def merge_data(trading_data, signal_data):
    """Merge the signal log and trading view data."""
    print(f"=== MERGE DEBUG ===")
    print(f"Trading data: {len(trading_data)} rows")
    print(f"Signal data: {len(signal_data)} rows")
    
    if not trading_data.empty:
        print(f"Trading ts_minute sample: {trading_data['ts_minute'].iloc[0]}")
        print(f"Trading ts_minute dtype: {trading_data['ts_minute'].dtype}")
    
    if not signal_data.empty:
        print(f"Signal ts_minute sample: {signal_data['ts_minute'].iloc[0]}")
        print(f"Signal ts_minute dtype: {signal_data['ts_minute'].dtype}")
    
    # ✅ Ensure both are tz-naive before merge
    if not trading_data.empty and trading_data['ts_minute'].dt.tz is not None:
        trading_data['ts_minute'] = trading_data['ts_minute'].dt.tz_localize(None)
    
    if not signal_data.empty and signal_data['ts_minute'].dt.tz is not None:
        signal_data['ts_minute'] = signal_data['ts_minute'].dt.tz_localize(None)
    
    data_yantri = pd.merge(trading_data, signal_data, on=['ts_minute', 'ticker'], how='left')
    
    data_yantri = data_yantri.fillna(value={'qty': 0})
    data_yantri = data_yantri.fillna(value={'signal_type': 0})
    
    print(f"Merged data: {len(data_yantri)} rows")
    print(f"Merged data with qty > 0: {(data_yantri['qty'] > 0).sum()}")
    print("==================\n")
    
    return data_yantri

def add_exits(data_yantri):
    entries = data_yantri[data_yantri['qty'] != 0]
    entries['exit_ts'] = entries['ts_minute'] + pd.Timedelta(minutes=10)
    
    data_yantri['exit_flag'] = np.where(data_yantri['ts_minute'].isin(entries['exit_ts']), 1, 0)
    
    data_yantri = data_yantri.merge(entries[['exit_ts', 'signal_type']], left_on='ts_minute', right_on='exit_ts', how='left')
    data_yantri.rename(columns={'signal_type_x': 'signal_type', 'signal_type_y': 'exit_signal_type'}, inplace=True)
    data_yantri.drop(columns='exit_ts', inplace=True)
    data_yantri = data_yantri.fillna(value={'exit_signal_type': 0})
    
    print(f" Signal exit data set with NaNs: {data_yantri[data_yantri['ts_minute'].isna()]} ")
    print(f" signals data entry minutes & exits: {pd.concat([data_yantri[data_yantri['qty'] > 0].groupby(['ticker'])['signal_type'].count(),data_yantri.groupby(['ticker'])['exit_flag'].sum()])}")

    return data_yantri

#"""Start Main function to process data with an existing SSH connection."""
def ssh_login_and_process_data(ssh_a, ssh_b, ssh_c, directory, keywords):
    print(f"ssh_login_and_process_data")
    print(f"Data passed from ssh_login_and_process_data directory: {directory}")
    global data_json, watchlist_json, default_dt, last_working_date  # ✅ Added last_working_date
    
    # ✅ Extract date from directory path
    import re
    match = re.search(r'/(\d{4}-\d{2}-\d{2})/', directory)
    if match:
        current_date = match.group(1)
        last_working_date = current_date  # Update global
        print(f"Processing date: {current_date}")
    else:
        current_date = last_working_date
        print(f"Could not extract date from directory, using: {current_date}")

    try:
        # Get records from both Estee machines
        signal_results_b, delayed_results_b = search_records(ssh_b, directory, keywords)
        for record in signal_results_b:
            record['source_server'] = 'server_b'
        
        print(f"search_records for old machine")
        signal_results_c, delayed_results_c = search_records(ssh_c, directory, keywords)
        for record in signal_results_c:
            record['source_server'] = 'server_c'
        
        # Combine records
        combined_results = signal_results_b + signal_results_c
        print(f"Combined Result: {len(combined_results)} total signals")

        try:
            # Convert to DataFrame for processing
            if combined_results:
                df_filtered = pd.DataFrame(combined_results)
                
                # Rename columns for consistency
                df_filtered = df_filtered.rename(columns={
                    'signal': 'final_signal',
                    'score': 'final_score'
                })
                
                # Convert numeric columns
                numeric_cols = ['epoch.time', 'final_score', 'bid_top_price', 'bid_price', 'ask_price']
                for col in numeric_cols:
                    if col in df_filtered.columns:
                        df_filtered[col] = pd.to_numeric(df_filtered[col], errors='coerce')
                
                # Parse timestamps
                df_filtered['epoch_time'] = df_filtered['epoch.time'].astype(int)
                df_filtered['epoch_time_ist'] = df_filtered['epoch_time'] + 19800
                df_filtered['ts'] = pd.to_datetime(df_filtered['epoch_time_ist'], unit='s')
                # Build tz-naive minute (floor seconds)
                df_filtered['ts_minute'] = df_filtered['ts'].dt.floor('T').dt.tz_localize(None)
                # If you prefer to explicitly set Asia/Kolkata then remove tz afterwards:
                # df_filtered['ts_minute'] = df_filtered['ts'].dt.tz_localize('UTC').dt.tz_convert('Asia/Kolkata').dt.tz_localize(None)

            else:
                df_filtered = pd.DataFrame()
                
        except Exception as e:
            print(f"Error processing df_filtered records: {e}")
            import traceback
            traceback.print_exc()
            df_filtered = pd.DataFrame()

        # Process data if valid
        if not df_filtered.empty and 'ticker' in df_filtered.columns:
            if df_filtered['ticker'].isna().all():
                print("⚠️ All ticker values are NaN, cannot process")
                watchlist_json = []
                data_json = []
                default_dt = current_date
            else:   
                # Remove rows with NaN tickers
                df_filtered = df_filtered.dropna(subset=['ticker'])
                
                watchlist = pd.DataFrame({'ticker': pd.unique(df_filtered['ticker'])})
                watchlist_json = watchlist.to_dict(orient='records')
                
                print(f"📋 Found {len(watchlist)} unique tickers: {watchlist['ticker'].tolist()}")
                
                # Process first ticker
                first_ticker = watchlist['ticker'].iloc[0]
                signal_data = process_dataframe(df_filtered[df_filtered['ticker'] == first_ticker])
                trading_data = fetch_trading_data(first_ticker)
                data_yantri = merge_data(trading_data, signal_data)
                data_yantri_exits = add_exits(data_yantri)
                print(f"data_yantri_exits processed: {data_yantri_exits.shape}")

                # ✅ FIX #3 — Only overwrite global data_json/watchlist_json if we have real data
                if not data_yantri_exits.empty:
                    data_json = data_yantri_exits.reset_index().to_dict(orient='records')
                    print("Sample of data_json:", data_json[-10:] if len(data_json) > 10 else data_json)
                    default_dt = current_date  # ✅ Set to the actual date being processed
                else:
                    print("⚠️ data_yantri_exits is empty — keeping previous data_json (if any)")

                
        elif not df_filtered.empty and 'ticker' not in df_filtered.columns:
            print("⚠️ No 'ticker' column found in df_filtered")
            print(f"Available columns: {df_filtered.columns.tolist()}")
            watchlist_json = []
            data_json = []
            default_dt = current_date  # ✅ Still set the date
        else:
            print("No trading data available (df_filtered is empty).")
            watchlist_json = []
            data_json = []
            default_dt = current_date  # ✅ Still set the date
            
    except Exception as e:
        print(f"Failed to process data: {e}")
        import traceback
        traceback.print_exc()
        # Set safe defaults on error
        watchlist_json = []
        data_json = []
        default_dt = current_date if 'current_date' in locals() else None

#"""Based on ticker Main function to process data with an existing SSH connection."""
def ssh_login_and_ticker_process_data(ssh_a, ssh_b, ssh_c, directory, keywords, ticker):
    print(f"ssh_login_and_ticker_process_data")
    global data_json, watchlist_json

    try:
        # Get records from both machines
        signal_results_b, delayed_results_b = search_records(ssh_b, directory, keywords)
        for record in signal_results_b:
            record['source_server'] = 'server_b'
            
        signal_results_c, delayed_results_c = search_records(ssh_c, directory, keywords)
        for record in signal_results_c:
            record['source_server'] = 'server_c'
        
        combined_results = signal_results_b + signal_results_c
        
        if combined_results:
            df_filtered = pd.DataFrame(combined_results)
            
            # Rename columns
            df_filtered = df_filtered.rename(columns={
                'signal': 'final_signal',
                'score': 'final_score'
            })
            
            # Convert numeric columns
            numeric_cols = ['epoch.time', 'final_score', 'bid_top_price', 'bid_price', 'ask_price']
            for col in numeric_cols:
                if col in df_filtered.columns:
                    df_filtered[col] = pd.to_numeric(df_filtered[col], errors='coerce')
            
            # Parse timestamps
            df_filtered['epoch_time'] = df_filtered['epoch.time'].astype(int)
            df_filtered['epoch_time_ist'] = df_filtered['epoch_time'] + 19800
            df_filtered['ts'] = pd.to_datetime(df_filtered['epoch_time_ist'], unit='s')
            df_filtered['ts_minute'] = pd.to_datetime(
                df_filtered['epoch_time_ist'] - df_filtered['ts'].dt.second,
                unit='s'
            )
        else:
            df_filtered = pd.DataFrame()
        
        print(f"Df_filtered: {df_filtered.head(10) if not df_filtered.empty else 'Empty'}")
        
        if not df_filtered.empty:
            print(f"Df_filtered data includes: {df_filtered['ticker'].unique()}")
            signal_data = process_dataframe(df_filtered)
            
            ticker_to_use = ticker if ticker else watchlist['ticker'].iloc[0]
            trading_data = fetch_trading_data(ticker_to_use)
            data_yantri = merge_data(trading_data, signal_data)
            data_yantri_exits = add_exits(data_yantri)
            
            data_json = data_yantri_exits.reset_index().to_dict(orient='records')
            
    except Exception as e:
        print(f"Failed to process data: {e}")
        import traceback
        traceback.print_exc()



app = Flask(__name__)
app.secret_key = 'your_secret_key'  # Used for session management

# User credentials
valid_username = os.getenv('login_user')
valid_password = os.getenv('login_pass')



"""@app.route('/price-movement')
def price_movement():
    return render_template('price_movement.html')"""

@app.route('/')
def index():
    # host=request.host
    # print(f'host:{host}')
    #domain redirection
    # if host == 'yantri.in:8080' or host == '34.173.235.92:8080':
    if 'username' in session:
      return redirect(url_for('home'))
    return redirect(url_for('login'))
    # elif host == 'yantri.ai:8080':
    #    return redirect("https://sites.google.com/yantri.ai/yantri-labs")
    # else:
    #    return "Default page for all other domains."


@app.route('/login', methods=['GET', 'POST'])
def login():
    if request.method == 'POST':
        username = request.form['username']
        password = request.form['password']

        if username == valid_username and password == valid_password:
            session['username'] = username
            return redirect(url_for('home'))
        else:
            flash('Invalid Credentials. Please try again.')

    return render_template('login.html')


@app.route('/home')
def home():
    if 'username' not in session:
        return redirect(url_for('login'))
    
    global last_working_date
    
    # Get latest date or use globally stored date
    latest_date = last_working_date if last_working_date else get_latest_date()
    print(f'Using date: {latest_date}')
    
    # ✅ Use the dynamic date
    directory = f'/home/estee/yantri/production/deployments/workspace/{latest_date}/logs/signal_logs_15bps/'
    
    ssh_a = connect_to_server_a(host_a, port_a, user_a, pem_file_a)
    ssh_b = connect_to_server_b(ssh_a, host_b, port_b, user_b, password_b)
    ssh_c = connect_to_server_c(ssh_a, host_c, port_c, user_b, password_c)
    
    keywords = ['BUY', 'SELL']
    ssh_login_and_process_data(ssh_a, ssh_b, ssh_c, directory, keywords)
    
    return render_template('index.html')


@app.route('/logout')
def logout():
    session.pop('username', None)
    return redirect(url_for('login'))



# Route for spotfire.html
@app.route('/spotfire')
def spotfire():
    return render_template('spotfire.html')

@app.route('/data')
def data():
    global data_json, watchlist_json, default_dt
    
    print(f"📊 /data endpoint called")
    print(f"   default_dt: {default_dt}")
    print(f"   watchlist: {len(watchlist_json)} tickers")
    print(f"   data: {len(data_json)} records")
    
    return jsonify({
        'data': data_json, 
        'watchlist': watchlist_json, 
        'default_date': default_dt
    })

@app.route('/price-movement-alerts')
def get_alerts():
    return jsonify({
        "timestamp": latest_timestamp,
        "alerts": latest_results
    })

@app.route('/minute-pnl-data')
def minute_pnl_data():
    try:
        # Get the latest date (or current date)
        date_str = last_working_date if last_working_date else datetime.now().strftime("%Y-%m-%d")
        minute_csv = f"minute_pnl_{date_str}.csv"
        
        if os.path.exists(minute_csv):
            df = pd.read_csv(minute_csv)
            # Convert to JSON for frontend
            return jsonify({
                'success': True,
                'data': df.to_dict(orient='records'),
                'date': date_str
            })
        else:
            return jsonify({
                'success': False,
                'error': f'No minute PNL data found for {date_str}'
            })
    except Exception as e:
        return jsonify({
            'success': False,
            'error': str(e)
        })
    
@app.route('/alert')
def alert():
    run_nse_scraper_and_generate_csv()
    try:
        earnings_df = pd.read_csv("today_nse_events_with_tickers.csv")
        earnings = earnings_df.to_dict(orient="records")
    except Exception as e:
        earnings = []

    overnight_data = get_overnight_movement_data()

    return render_template("alert.html", data=overnight_data, earnings=earnings)

@app.route('/earnings-alert')
def earnings_alert():
    try:
        df = pd.read_csv("today_nse_events_with_tickers.csv")
        return jsonify(df.to_dict(orient="records"))
    except Exception as e:
        return jsonify({"error": str(e)})    

@app.route('/ticker-data/<ticker>', methods=['GET'])
def get_ticker_data(ticker):
    date = request.args.get('date')  # Get the date from query parameters
    print(f"App route Ticker selected: {ticker}")
    print(f"App route ticker selected date: {date}")
    t_directory = f'/home/estee/yantri/production/deployments/workspace/{date}/logs/signal_logs_15bps/'
    print(f"Directory Path: {t_directory}")
    t_keywords = ['BUY', 'SELL']
    # ensure_ssh_connection()
    # Call the function with the ticker
    ssh_a = connect_to_server_a(host_a, port_a, user_a, pem_file_a)
    ssh_b = connect_to_server_b(ssh_a, host_b, port_b, user_b, password_b)
    ssh_c = connect_to_server_b(ssh_a, host_c, port_c, user_b, password_c)
    ssh_login_and_ticker_process_data(ssh_a, ssh_b, ssh_c, t_directory, t_keywords, ticker)
    # print(f"SSH connection is closed")
    # Assuming data_json is updated by the function
    data = {"data": data_json}  # Replace with actual data processing logic
    return jsonify(data)


@app.route('/your-endpoint', methods=['GET'])
def handle_date():
    global last_working_date
    
    selected_date = request.args.get('date')
    print(f"📅 Date selected via API: {selected_date}")
    
    if not selected_date:
        print("❌ ERROR: No date provided")
        return jsonify({"error": "No date provided"}), 400
    
    # ✅ Update global
    last_working_date = selected_date
    print(f"✅ Global last_working_date updated to: {last_working_date}")
    
    directory = f'/home/estee/yantri/production/deployments/workspace/{selected_date}/logs/signal_logs_15bps/'
    print(f"📂 Directory: {directory}")
    
    keywords = ['BUY', 'SELL']
    
    try:
        print(f"🔌 Connecting to servers for date {selected_date}...")
        ssh_a = connect_to_server_a(host_a, port_a, user_a, pem_file_a)
        ssh_b = connect_to_server_b(ssh_a, host_b, port_b, user_b, password_b)
        ssh_c = connect_to_server_c(ssh_a, host_c, port_c, user_b, password_c)
        
        print(f"🔍 Processing data for {selected_date}...")
        ssh_login_and_process_data(ssh_a, ssh_b, ssh_c, directory, keywords)
        
        print(f"✅ Data processed for {selected_date}")
        print(f"📊 Returning {len(data_json)} records, {len(watchlist_json)} tickers")
        
        date_data = {
            "data": data_json, 
            'watchlist': watchlist_json,
            'default_date': default_dt
        }
        return jsonify(date_data)
    
    except Exception as e:
        print(f"❌ Error processing date {selected_date}: {e}")
        import traceback
        traceback.print_exc()
        return jsonify({"error": f"Failed to process date: {str(e)}"}), 500

def last_working_day(date):
    if date.weekday() == 0:  # Monday
        return date - timedelta(days=3)  # Go back to Friday
    elif date.weekday() == 6:  # Sunday
        return date - timedelta(days=2)
    elif date.weekday() == 5:  # Saturday
        return date - timedelta(days=1)
    else:
        return date - timedelta(days=1)  # Normal case

# CODE OF OVERNIGHT MOVEMENT
NSE_HOLIDAYS_2025 = {
    "2025-02-26", "2025-03-14", "2025-03-31", "2025-04-10",
    "2025-04-14", "2025-04-18", "2025-05-01", "2025-08-15",
    "2025-08-27", "2025-10-02", "2025-10-21", "2025-10-22",
    "2025-11-05", "2025-12-25"
}

def last_working_day(today):
    """Return the most recent NSE working day (excludes Sat, Sun, holidays)."""
    yday = today - timedelta(days=1)
    while yday.weekday() >= 5 or yday.strftime('%Y-%m-%d') in NSE_HOLIDAYS_2025:
        yday -= timedelta(days=1)
    return yday

def get_overnight_movement_data():
    try:
        from tvDatafeed import TvDatafeed, Interval

        tv = TvDatafeed()
        today = datetime.now()
        yesterday = last_working_day(today)

        # Target times
        time_yday = yesterday.strftime('%Y-%m-%d') + ' 15:25'
        time_today = today.strftime('%Y-%m-%d') + ' 09:55'

        # Fetch NIFTY & VIX data
        nifty_df = tv.get_hist('NIFTY', 'NSE', interval=Interval.in_5_minute, n_bars=150)
        vix_df = tv.get_hist('INDIAVIX', 'NSE', interval=Interval.in_5_minute, n_bars=150)

        if nifty_df is None or vix_df is None:
            return {"error": "❌ Failed to fetch data for NIFTY or IndiaVIX"}

        def get_price(df, target_time):
            try:
                row = df[df.index.strftime('%Y-%m-%d %H:%M') == target_time]
                return float(row['close'].iloc[0]) if not row.empty else None
            except Exception as e:
                print(f"⚠️ Error in get_price(): {e}")
                return None

        # Get start & end prices
        nifty_start = get_price(nifty_df, time_yday)
        nifty_end = get_price(nifty_df, time_today)
        vix_start = get_price(vix_df, time_yday)
        vix_end = get_price(vix_df, time_today)

        if None in [nifty_start, nifty_end, vix_start, vix_end]:
            return {"error": "⚠️ Missing some price data."}

        # Calculate % changes
        nifty_change = (nifty_end - nifty_start) / nifty_start * 100
        vix_change = vix_end - vix_start
        vix_alert = "Triggered" if abs(vix_change) > 1.0 else "Not triggered"

        return {
            "nifty_change": round(nifty_change, 2),
            "vix_change": round(vix_change, 2),
            "vix_alert": vix_alert,
            "prev_working_day": yesterday.strftime('%Y-%m-%d')
        }

    except Exception as e:
        print(f"Unexpected error: {e}")
        return {"error": f"❌ Unexpected Error: {str(e)}"}


@app.route('/overnight-movement')
def overnight_movement():
    try:
        data = get_overnight_movement_data()
        return jsonify(data)
    except Exception as e:
        return jsonify({"message": f"❌ Unexpected Error: {str(e)}"}), 500

# Code for sending overnight messge to google chat

import requests

GOOGLE_CHAT_WEBHOOK = "https://chat.googleapis.com/v1/spaces/AAAAyKP6k-Y/messages?key=AIzaSyDdI0hCZtE6vySjMm-WEfRq3CPzqKqqsHI&token=jP-tN6i23TrQSzEeGSnuwWuA3T0Mr09rM23opvvC7so"
def send_to_google_chat(message):
    payload = {"text": message}
    headers = {"Content-Type": "application/json"}

    try:
        response = requests.post(GOOGLE_CHAT_WEBHOOK, json=payload, headers=headers)
        if response.status_code == 200:
            print("✅ Sent message to Google Chat.")
        else:
            print(f"❌ Google Chat error: {response.status_code} - {response.text}")
    except Exception as e:
        print(f"❌ Failed to send to Google Chat: {e}")


def send_overnight_summary_to_chat():
    data = get_overnight_movement_data()

    if "error" in data:
        message = f"⚠️ Could not fetch overnight data.\n{data['error']}"
    else:
        message = (
            f" *Overnight Market Summary*\n"
            f"NIFTY50: {data['nifty_change']}%\n"
            f"INDIAVIX: {data['vix_change']}\n"
            f" VIX Alert: {data['vix_alert']}"
        )

    send_to_google_chat(message)

# ---- EARNINGS TRACKING FUNCTIONS ----
def load_sent_tickers():
    """
    Load the list of tickers already sent today.
    Returns: dict with structure:
        {
            "date": "2025-01-15",
            "tickers": ["RELIANCE", "TCS", "INFY"],
            "last_check": "10:30:00"
        }
    """
    if not os.path.exists(SENT_TICKERS_FILE):
        return {"date": None, "tickers": [], "last_check": None}
    
    try:
        with open(SENT_TICKERS_FILE, "r") as f:
            data = json.load(f)
        
        # Reset if it's a new day
        today = datetime.now().strftime("%Y-%m-%d")
        if data.get("date") != today:
            print(f"📅 New trading day detected. Resetting sent tickers.")
            return {"date": today, "tickers": [], "last_check": None}
        
        return data
    except Exception as e:
        print(f"⚠️ Error loading sent tickers: {e}")
        return {"date": None, "tickers": [], "last_check": None}


def save_sent_tickers(tickers_list, check_time=None):
    """
    Save the updated list of sent tickers.
    
    Args:
        tickers_list: List of ticker symbols already sent
        check_time: Time of the check (e.g., "10:30:00")
    """
    today = datetime.now().strftime("%Y-%m-%d")
    if check_time is None:
        check_time = datetime.now().strftime("%H:%M:%S")
    
    data = {
        "date": today,
        "tickers": sorted(list(set(tickers_list))),  # Remove duplicates and sort
        "last_check": check_time
    }
    
    try:
        with open(SENT_TICKERS_FILE, "w") as f:
            json.dump(data, f, indent=2)
        print(f"✅ Saved {len(data['tickers'])} sent tickers to {SENT_TICKERS_FILE}")
    except Exception as e:
        print(f"❌ Error saving sent tickers: {e}")


def check_earnings_update_at_noon():
    """
    Scheduled job that runs at 12:00.
    Re-scrapes NSE and sends only NEW announcements.
    """
    print("\n" + "="*60)
    print("🕛 12:00 EARNINGS UPDATE CHECK")
    print("="*60)
    
    try:
        # 1. Re-scrape NSE website
        print("\n1️⃣ Re-scraping NSE website...")
        run_nse_scraper_and_generate_csv()
        
        # 2. Send only NEW announcements
        print("\n2️⃣ Checking for new announcements...")
        send_earnings_announcement_to_chat(is_update=True)
        
        print("\n✅ 12:00 earnings update complete")
        print("="*60 + "\n")
        
    except Exception as e:
        print(f"❌ Error in 12:00 earnings check: {e}")
        import traceback
        traceback.print_exc()
        send_to_google_chat("⚠️ Failed to fetch 12:00 earnings update.")

# CODE OF EARNINGS ANNOUNCEMENT

def run_nse_scraper_and_generate_csv():
    from selenium import webdriver
    from selenium.webdriver.chrome.options import Options
    from selenium.webdriver.chrome.service import Service
    from selenium.webdriver.common.by import By
    from selenium.webdriver.support.ui import WebDriverWait
    from selenium.webdriver.support import expected_conditions as EC
    from webdriver_manager.chrome import ChromeDriverManager

    import pandas as pd
    from datetime import datetime
    import os

    print("🔁 Starting NSE earnings scraper...")

    options = Options()
    options.add_argument('--headless')
    options.add_argument('--disable-blink-features=AutomationControlled')
    options.add_argument('--window-size=1920,1080')
    options.add_argument('--disable-gpu')
    options.add_argument("user-agent=Mozilla/5.0")

    driver = webdriver.Chrome(service=Service(ChromeDriverManager().install()), options=options)

    try:
        driver.get("https://www.nseindia.com")
        time.sleep(2)
        driver.get("https://www.nseindia.com/companies-listing/corporate-filings-event-calendar")
        wait = WebDriverWait(driver, 15)
        one_day_button = wait.until(EC.presence_of_element_located((By.CSS_SELECTOR, 'ul.dayslisting a[data-val="1D"]')))
        driver.execute_script("arguments[0].scrollIntoView(true);", one_day_button)
        time.sleep(1)
        driver.execute_script("arguments[0].click();", one_day_button)
        wait.until(EC.presence_of_element_located((By.ID, "CFeventCalendarTable")))
        time.sleep(2)

        rows = driver.find_elements(By.CSS_SELECTOR, "#CFeventCalendarTable tbody tr")
        print(f"\n📅 Found {len(rows)} events for today:\n")

        scraped_data = []
        for row in rows:
            tds = row.find_elements(By.TAG_NAME, "td")
            if len(tds) >= 5:
                symbol = tds[0].text.strip().upper()
                company = tds[1].text.strip()
                purpose = tds[2].text.strip()
                details = tds[3].text.strip()
                record_date = tds[4].text.strip()
                if symbol:  # avoid empty rows
                    scraped_data.append({
                        "symbol": symbol,
                        "company": company,
                        "purpose": purpose,
                        "details": details,
                        "record_date": record_date
                    })
                    print(f"📌 {symbol} | {company} | {purpose} | {record_date}")

        if not scraped_data:
            print("⚠️ No usable rows found.")
            return

        df_scraped = pd.DataFrame(scraped_data)

        if not os.path.exists("c3_security_mapping.csv"):
            raise FileNotFoundError("❌ Mapping file 'c3_security_mapping.csv' not found.")

        df_map = pd.read_csv("c3_security_mapping.csv")
        df_map["nse_ticker"] = df_map["nse_ticker"].str.upper()
        df_scraped["symbol"] = df_scraped["symbol"].str.upper()

        merged_df = pd.merge(df_scraped, df_map, how="inner", left_on="symbol", right_on="nse_ticker")
        today_str = datetime.today().strftime("%d-%b-%Y")
        merged_df["announcement_date"] = today_str

        final_columns = ["symbol", "company", "purpose", "details", "record_date", "announcement_date"]
        merged_df.to_csv("today_nse_events_with_tickers.csv", index=False, columns=final_columns)

        print(f"\n✅ Saved output to today_nse_events_with_tickers.csv")

    except Exception as e:
        print("❌ Error in scraper:", e)

    finally:
        driver.quit()

def send_earnings_announcement_to_chat(is_update=False):
    """
    Send earnings announcements to Google Chat.
    Only sends NEW tickers that haven't been sent before.
    
    Args:
        is_update: If True, this is the 12:00 update check
    """
    try:
        # Load already-sent tickers
        sent_data = load_sent_tickers()
        already_sent = set(sent_data.get("tickers", []))
        
        # Load current scraped data
        if not os.path.exists("today_nse_events_with_tickers.csv"):
            print("⚠️ No earnings CSV found. Skipping.")
            # ✅ FIXED: Send alert even when CSV is missing
            if is_update:
                send_to_google_chat("ℹ️ *12:00 Earnings Update:* No earnings data available.")
            else:
                send_to_google_chat("⚠️ No earnings announcements found for today.")
            return
        
        df = pd.read_csv("today_nse_events_with_tickers.csv")
        
        if df.empty:
            message = "📢 No earnings announcements found for today."
            if not is_update:
                send_to_google_chat(message)
            else:
                # ✅ FIXED: Always send update message
                send_to_google_chat("ℹ️ *12:00 Earnings Update:* No new announcements since morning.")
            return
        
        # ... rest of the function remains the same
        
        # Filter to only NEW tickers
        current_tickers = set(df["symbol"].str.upper())
        new_tickers = current_tickers - already_sent
        
        if is_update:
            # This is the 12:00 check
            if not new_tickers:
                message = "ℹ️ *12:00 Earnings Update:* No new announcements since morning."
                print(message)
                send_to_google_chat(message)
                return
            
            # Filter DataFrame to only new tickers
            df_new = df[df["symbol"].str.upper().isin(new_tickers)]
            
            message_lines = [
                "🔔 *12:00 Earnings Update - NEW Announcements:*",
                f"({len(new_tickers)} new since {sent_data.get('last_check', '10:30')})\n"
            ]
            
            for _, row in df_new.iterrows():
                line = f"🔹 {row['symbol']}: {row['purpose']} ({row['company']})"
                message_lines.append(line)
            
            message = "\n".join(message_lines)
            
        else:
            # This is the morning check (10:30)
            message_lines = [
                "📈 *Today's Earnings Announcements:*",
                f"(Total: {len(df)} tickers)\n"
            ]
            
            for _, row in df.iterrows():
                line = f"🔹 {row['symbol']}: {row['purpose']} ({row['company']})"
                message_lines.append(line)
            
            message = "\n".join(message_lines)
        
        # Send to chat
        send_to_google_chat(message)
        
        # Update tracking file with ALL tickers (old + new)
        all_sent = already_sent.union(current_tickers)
        check_time = datetime.now().strftime("%H:%M:%S")
        save_sent_tickers(list(all_sent), check_time)
        
        print(f"✅ Sent {'update with' if is_update else ''} {len(new_tickers if is_update else current_tickers)} announcements")

    except Exception as e:
        print(f"❌ Failed to send earnings message: {e}")
        import traceback
        traceback.print_exc()
        send_to_google_chat("⚠️ Failed to send earnings announcement to chat.")
        

# CODE FOR 8% TICKER PRICE MOVEMENT 
# Required Globals
latest_results = []
latest_timestamp = "—"

# Read tickers
df = pd.read_csv(r"C:\yantri_labs\TARS\c3_security_mapping.csv")
all_tickers = df['nse_ticker'].dropna().unique().tolist()

# Utility to get last 10-minute mark
def get_last_10_min_mark(now=None):
    if not now:
        now = datetime.now()
    return now.replace(minute=(now.minute // 10) * 10, second=0, microsecond=0)

# ✅ Fetch data from yfinance
def fetch_yf_data(ticker):
    try:
        t = yf.Ticker(f"{ticker}.NS")
        hist = t.history(period="2d", interval="1m")
        return t, hist if not hist.empty else (t, None)
    except Exception as e:
        print(f"[x] {ticker} failed: {e}")
        return None, None

warnings.simplefilter(action='ignore', category=FutureWarning)

# 📈 Price check logic
def update_price_alerts():
    global latest_results, latest_timestamp
    now = get_last_10_min_mark()
    results = []

    print(f"[🕒] Running price check at {now.strftime('%H:%M')}")

    for ticker in all_tickers:
        t, hist = fetch_yf_data(ticker)
        if hist is None or len(hist) < 2:
            continue

        try:
            prev_close = t.info.get("previousClose", None)

            if prev_close is None:
                hist.index = pd.to_datetime(hist.index)
                yesterday = (datetime.now() - timedelta(days=1)).date()
                yest_data = hist[hist.index.normalize() == pd.Timestamp(yesterday)]
                if not yest_data.empty:
                    prev_close = yest_data.iloc[-1]["Close"]
                else:
                    continue  # Skip if no prev close

            hist.index = pd.to_datetime(hist.index)
            current = hist.iloc[-1]["Close"]

            change_pct = ((current - prev_close) / prev_close) * 100
            tag = "[ALERT]" if abs(change_pct) >= 8 else "[INFO]"
            results.append(f"{tag} {ticker}: {change_pct:+.2f}% (Prev Close: {prev_close:.2f}, Current: {current:.2f})")

        except Exception as e:
            print(f"⚠️ Error for {ticker}: {e}")
            continue

        time.sleep(0.1)

    latest_results = results
    latest_timestamp = now.strftime("%H:%M")

    print(f"\n📢 Price Movement Alerts at {latest_timestamp}")
    if not results:
        print("No tickers moved significantly (±8%).")
    else:
        for line in results:
            print(line)
            

def start_scheduler():
    if not scheduler.running:
        scheduler.start()
        print("✅ Scheduler started successfully")
    send_price_movement_alerts_to_chat()


#code for sending price alert to the gmeet
def send_price_movement_alerts_to_chat():
    now = get_last_10_min_mark()
    message_lines = []
    
    for ticker in all_tickers:
        t, hist = fetch_yf_data(ticker)
        if hist is None or len(hist) < 2:
            continue

        try:
            prev_close = t.info.get("previousClose", None)

            if prev_close is None:
                hist.index = pd.to_datetime(hist.index)
                yesterday = (datetime.now() - timedelta(days=1)).date()
                yest_data = hist[hist.index.normalize() == pd.Timestamp(yesterday)]
                if not yest_data.empty:
                    prev_close = yest_data.iloc[-1]["Close"]
                else:
                    continue

            hist.index = pd.to_datetime(hist.index)
            current = hist.iloc[-1]["Close"]

            change_pct = ((current - prev_close) / prev_close) * 100

            # Only trigger alert if >= 8% move
            if abs(change_pct) >= 8:
                status = "🔴 Drop" if change_pct < 0 else "🟢 Surge"
                message_lines.append(
                    f"{ticker}\t{prev_close:.2f}\t{current:.2f}\t{change_pct:+.2f}%\t{status}"
                )

        except Exception as e:
            print(f"⚠️ Error for {ticker}: {e}")
            continue

        time.sleep(0.1)

    # Send only if there are alerts
    if message_lines:
        final_message = (
            f"📢 *Price Movement Alert* (±8%) at {now.strftime('%H:%M')}\n\n"
            "Ticker\tPrev Close\tLast\tChange (%)\tStatus\n" +
            "\n".join(message_lines)
        )
        send_to_google_chat(final_message)

# ---- HOURLY TRADE CHECKING ----
def check_trade_activity_30min_window(data_json, date_str, check_time_str, timezone_str='Asia/Kolkata'):
    """
    Check trade activity for a specific 30-minute window.
    
    Args:
        data_json: List of trade records
        date_str: Date string (YYYY-MM-DD)
        check_time_str: Start time of window (HH:MM format, e.g., "10:00", "10:30")
        timezone_str: Timezone (default: Asia/Kolkata)
    
    Example:
        check_time_str = "10:00" → checks 10:00:00 to 10:29:59
        check_time_str = "10:30" → checks 10:30:00 to 10:59:59
    """
    ist = pytz.timezone(timezone_str)
    
    # Parse the check time
    start_dt = ist.localize(datetime.strptime(f"{date_str} {check_time_str}:00", "%Y-%m-%d %H:%M:%S"))
    end_dt = start_dt + timedelta(minutes=30) - timedelta(seconds=1)  # 29:59
    
    window_str = f"{start_dt.strftime('%H:%M')}–{end_dt.strftime('%H:%M')} IST"
    print(f"\n🔍 Checking trades for window {window_str}")
    
    # Handle empty data
    if not data_json or len(data_json) == 0:
        message = f"ℹ️ No trade activity detected in window {window_str}."
        print(message)
        send_to_google_chat(message)
        return
    
    # Filter trades in this 30-minute window
    trades_in_period = []
    for d in data_json:
        if d.get("qty", 0) == 0:
            continue
        if "ts_minute" not in d or d['ts_minute'] is None:
            continue
        
        try:
            ts_val = pd.to_datetime(d["ts_minute"], errors="coerce", utc=True).tz_convert(ist)
            if ts_val is pd.NaT:
                continue
            if start_dt <= ts_val <= end_dt:
                trades_in_period.append(d)
        except Exception:
            continue
    
    # Send report
    if trades_in_period:
        tickers = sorted(set(d['ticker'] for d in trades_in_period if 'ticker' in d))
        num_trades = len(trades_in_period)
        message = (f"📊 Trade activity detected for window {window_str}:\n"
                   f"   Trades: {num_trades}\n"
                   f"   Tickers: {', '.join(tickers)}")
    else:
        message = f"ℹ️ No trade activity detected in window {window_str}."
    
    print(message)
    try:
        send_to_google_chat(message)
    except Exception as e:
        print(f"❌ Failed to send to Google Chat: {e}")


def job_wrapper_30min():
    """
    Wrapper function called by scheduler every 30 minutes.
    Checks trades from the PREVIOUS 30-minute window.
    
    Schedule:
        10:30 → checks 10:00-10:29
        11:00 → checks 10:30-10:59
        11:30 → checks 11:00-11:29
        12:00 → checks 11:30-11:59
        ...
        15:00 → checks 14:30-14:59
        15:30 → checks 15:00-15:29 (final window)
    """
    global last_working_date
    
    try:
        now = datetime.now(pytz.timezone('Asia/Kolkata'))
        print(f"[DEBUG] job_wrapper_30min fired at {now.strftime('%Y-%m-%d %H:%M:%S')}")
        
        # Calculate the START of the previous 30-minute window
        current_minute = now.minute
        current_hour = now.hour
        
        # Determine which 30-min slot we're checking
        if current_minute >= 30:
            # We're at HH:30, check HH:00-HH:29
            check_hour = current_hour
            check_minute = 0
        else:
            # We're at HH:00, check (HH-1):30-(HH-1):59
            check_hour = current_hour - 1
            check_minute = 30
        
        check_time_str = f"{check_hour:02d}:{check_minute:02d}"
        
        # ✅ FIXED: Validate trading hours (only check 10:00-15:00)
        if check_hour < 10 or check_hour > 15:
            print(f"[DEBUG] Skipped - outside trading hours (check_time={check_time_str})")
            return

        # ✅ NEW: Stop processing after 15:00 check (which runs at 15:30)
        if check_hour == 15 and check_minute > 0:
            print(f"[DEBUG] Skipped - after 15:00 window (check_time={check_time_str})")
            return
        
        # Get trade date
        trade_date = now.strftime('%Y-%m-%d') if last_working_date is None else last_working_date
        pnl_csv = f"pnl_{trade_date}.csv"
        
        print(f"[DEBUG] Checking window starting at {check_time_str}")
        
        # Check if PNL file exists
        if not os.path.exists(pnl_csv):
            print(f"⚠️ PNL file not found: {pnl_csv}")
            check_trade_activity_30min_window([], trade_date, check_time_str)
            return
        
        try:
            # Load PNL data
            live_pnl_df = pd.read_csv(pnl_csv)
            print(f"[DEBUG] Loaded {len(live_pnl_df)} records from {pnl_csv}")
            
            if live_pnl_df.empty:
                check_trade_activity_30min_window([], trade_date, check_time_str)
                return
            
            # Prepare data
            live_pnl_df['signal.send.time'] = pd.to_datetime(live_pnl_df['signal.send.time'], errors='coerce')
            live_pnl_df['ts_minute'] = live_pnl_df['signal.send.time'].dt.floor('min')
            live_pnl_df['qty'] = live_pnl_df['final_score']
            
            fresh_data = live_pnl_df.to_dict(orient='records')
            
            # Check the 30-minute window
            check_trade_activity_30min_window(fresh_data, trade_date, check_time_str)
            
        except Exception as read_error:
            print(f"❌ Error reading PNL CSV: {read_error}")
            import traceback
            traceback.print_exc()
            return
            
    except Exception as e:
        print(f"[ERROR] job_wrapper_30min encountered: {e}")
        import traceback
        traceback.print_exc()   

# ---- CODE FOR BT PNL FOR THE DAY ----
import pytz
import os
import json
import pandas as pd
import numpy as np
import re
import shlex
from datetime import datetime, timedelta, time as dt_time
from queue import Queue
from threading import Thread
from apscheduler.schedulers.background import BackgroundScheduler

# ---- REPLAY MODE CONFIG ----
REPLAY_MODE = os.getenv("REPLAY_MODE", "0") == "1"   # Enable real-time replay mode
REPLAY_DATE = os.getenv("REPLAY_DATE") if REPLAY_MODE else None    # for replaying previous day
# âœ… Force clear replay settings in live mode
if not REPLAY_MODE:
    REPLAY_DATE = None


LAST_EPOCH_FILE = "last_processed_epoch.json"

if os.path.exists(LAST_EPOCH_FILE):
    with open(LAST_EPOCH_FILE, "r") as f:
        last_processed_epoch = json.load(f).get("last_epoch", 0)
else:
    last_processed_epoch = 0

# Global queue for sequential execution
job_queue = Queue()

def worker():
    """Worker to process entry/exit jobs sequentially"""
    while True:
        job_fn, args = job_queue.get()
        try:
            job_fn(*args)
        except Exception as e:
            print(f"❌ Worker job failed: {e}")
        finally:
            job_queue.task_done()

Thread(target=worker, daemon=True).start()

# ---- GLOBAL STORAGE ----
deferred_exit_jobs = []  # List of (minute_key, base_epoch, ticker, source_server, process_at_minute)
processed_minutes = 0

# ---- ENTRY FETCH (SIMPLIFIED - ALWAYS DEFER) ----
def entry_fetch_job(minute_ts, sim_now=None):
    global pnl_df, ssh_b, ssh_c, directory, last_working_date, last_processed_epoch, deferred_exit_jobs
    new_signals = pd.DataFrame()
    try:
        # Update directory from minute_ts
        date_from_minute = minute_ts.split()[0]
        directory = f'/home/estee/yantri/production/deployments/workspace/{date_from_minute}/logs/signal_logs_15bps/'
        last_working_date = date_from_minute
        
        print(f"🔍 Processing minute: {minute_ts}")
        
        ist = pytz.timezone("Asia/Kolkata")
        minute_dt = ist.localize(datetime.strptime(minute_ts, "%Y-%m-%d %H:%M"))
        
        # ✅ MODIFIED: Add overlap window (5 seconds into next minute)
        start_epoch = int(minute_dt.astimezone(pytz.UTC).timestamp())
        end_epoch = start_epoch + 64  # 60s + 5s overlap buffer
        
        # ✅ NEW: Track what we've already processed to avoid reprocessing
        # For first minute of the day, start from 0
        effective_start = max(start_epoch, last_processed_epoch + 1)
        
        print(f"   Epoch range: {effective_start} - {end_epoch} (including {end_epoch - start_epoch}s window)")
        
        keywords = ['BUY', 'SELL']
        
        # Fetch with extended window
        signal_results_b, _ = search_records(ssh_b, directory, keywords, effective_start, end_epoch)
        for record in signal_results_b:
            record['source_server'] = 'server_b'
        
        signal_results_c, _ = search_records(ssh_c, directory, keywords, effective_start, end_epoch)
        for record in signal_results_c:
            record['source_server'] = 'server_c'
        
        signal_results = signal_results_b + signal_results_c
        
        if not signal_results:
            last_processed_epoch = end_epoch
            with open(LAST_EPOCH_FILE, "w") as f:
                json.dump({"last_epoch": int(last_processed_epoch)}, f)
            return
        
        df = pd.DataFrame(signal_results)
        
        if df.empty:
            last_processed_epoch = end_epoch
            return
        
        # Convert and filter
        numeric_cols = ["epoch.time", "bid_top_price", "ask_top_price", "score"]
        for col in numeric_cols:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')
        
        df["signal.send.time"] = pd.to_datetime(
            last_working_date + " " + df["time"].astype(str).str.strip(),
            errors='coerce',
            format='%Y-%m-%d %H:%M:%S.%f'
        )
        
        if df["signal.send.time"].dt.tz is None:
            df["signal.send.time"] = df["signal.send.time"].dt.tz_localize('Asia/Kolkata', ambiguous='NaT')
        
        df = df.dropna(subset=["signal.send.time"])
        
        df_filtered = df[
            (df["score"] == 3) &
            (df["signal.send.time"].dt.time >= dt_time(10, 0)) &
            (df["signal.send.time"].dt.time <= dt_time(15, 0))
        ].copy()
        
        if df_filtered.empty:
            last_processed_epoch = end_epoch
            return
        
        # Prepare DataFrame
        df_filtered['bid_top_price_600'] = np.nan
        df_filtered['ask_top_price_600'] = np.nan
        df_filtered['mid_price_600'] = np.nan
        df_filtered['exit_data_available'] = False
        df_filtered['exit_epoch_found'] = np.nan     
        df_filtered['exit_epoch_diff'] = np.nan 
        df_filtered['signal_minute'] = df_filtered['signal.send.time'].dt.floor('min')
        df_filtered['pnl'] = 0.0
        
        df_filtered = df_filtered.rename(columns={
            'signal': 'final_signal',
            'score': 'final_score'
        })
        
        # ✅ ENHANCED DEDUPLICATION: Use composite key
        output_csv = f"pnl_{last_working_date}.csv"
        if os.path.exists(output_csv):
            try:
                existing_df = pd.read_csv(output_csv)
                if 'signal.send.time' in existing_df.columns:
                    existing_df['signal.send.time'] = pd.to_datetime(existing_df['signal.send.time'])
                if 'signal_minute' in existing_df.columns:
                    existing_df['signal_minute'] = pd.to_datetime(existing_df['signal_minute'])
                
                # Create unique key: epoch + ticker + source_server
                if not df_filtered.empty:
                    existing_df['_key'] = (
                        existing_df['epoch.time'].astype(str) + '_' + 
                        existing_df['ticker'] + '_' + 
                        existing_df['source_server']
                    )
                    df_filtered['_key'] = (
                        df_filtered['epoch.time'].astype(str) + '_' + 
                        df_filtered['ticker'] + '_' + 
                        df_filtered['source_server']
                    )
                    
                    # Filter out duplicates (from overlap window)
                    new_signals = df_filtered[~df_filtered['_key'].isin(existing_df['_key'])].copy()
                    
                    if not new_signals.empty:
                        print(f"✅ Adding {len(new_signals)} new signals (filtered {len(df_filtered) - len(new_signals)} duplicates from overlap)")
                        new_signals = new_signals.drop(columns=['_key'])
                        existing_df = existing_df.drop(columns=['_key'])
                        pnl_df = pd.concat([existing_df, new_signals], ignore_index=True)
                    else:
                        print(f"ℹ️ All {len(df_filtered)} signals already processed (overlap window)")
                        existing_df = existing_df.drop(columns=['_key'])
                        pnl_df = existing_df
                else:
                    pnl_df = existing_df
                    
            except Exception as e:
                print(f"⚠️ Error reading CSV: {e}")
                pnl_df = df_filtered.copy()
        else:
            pnl_df = df_filtered.copy()
            new_signals = df_filtered.copy()
        pnl_df.to_csv(output_csv, index=False)
        
        # Schedule exits (10 minutes later)
        exit_minute = minute_dt + timedelta(minutes=10)
        exit_minute_key = exit_minute.strftime("%Y-%m-%d %H:%M")
        
        # Only schedule exits for NEW signals (not duplicates)
        signals_to_exit = new_signals if 'new_signals' in locals() and not new_signals.empty else df_filtered
        
        for _, row in signals_to_exit.iterrows():
            base_epoch = int(row["epoch.time"])
            ticker = row["ticker"]
            source_server = row["source_server"]
            
            deferred_exit_jobs.append({
                'base_epoch': base_epoch,
                'ticker': ticker,
                'source_server': source_server,
                'process_at_minute': exit_minute_key,
                'entry_minute': minute_ts
            })
        
        # ✅ FIX: Update last processed to ACTUAL last signal found
        if not signal_results:
            # No signals found, advance to end of window
            last_processed_epoch = end_epoch
            print(f"   📌 No signals found, advancing to epoch {end_epoch}")
        else:
            # Find the maximum epoch from actual signals
            max_signal_epoch = max([int(float(r['epoch.time'])) for r in signal_results])
            last_processed_epoch = max_signal_epoch
            print(f"   📌 Last signal found at epoch {max_signal_epoch}")
        
        with open(LAST_EPOCH_FILE, "w") as f:
            json.dump({"last_epoch": int(last_processed_epoch)}, f)
        
    except Exception as e:
        print(f"❌ Error in EntryFetch({minute_ts}): {e}")
        import traceback
        traceback.print_exc()


# ---- EXIT FETCH (WITH ENHANCED DEBUGGING) ----
def exit_fetch_job(base_epoch, ticker, source_server):
    """
    Fetch exit data with fuzzy matching - IGNORES SCORE FILTER.
    """
    global pnl_df, ssh_b, ssh_c, last_working_date, directory
    
    try:
        ssh = ssh_b if source_server == "server_b" else ssh_c
        
        target_epoch = int(base_epoch + 600)
        FUZZY_WINDOW = 5
        search_start = target_epoch - FUZZY_WINDOW
        search_end = target_epoch + FUZZY_WINDOW
        
        print(f"🔍 Searching exit for {ticker} (entry epoch: {base_epoch})")
        print(f"   Target: {target_epoch}, Range: [{search_start}, {search_end}]")
        
        # ✅ USE NEW FUNCTION - no score filtering
        candidates = search_exit_records(ssh, directory, ticker, search_start, search_end)
        
        if not candidates:
            print(f"❌ Exit NOT found in fuzzy window: {ticker} entry={base_epoch} → exit={target_epoch}±{FUZZY_WINDOW}")
            
            # Log missing exit
            with open("missing_exit_signals.csv", "a") as f:
                timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                f.write(f"{timestamp},{base_epoch},{ticker},{target_epoch},{source_server}\n")
            return
        
        # Find closest match to target epoch
        best_match = min(candidates, key=lambda x: abs(x['epoch'] - target_epoch))
        epoch_diff = abs(best_match['epoch'] - target_epoch)
        
        print(f"✅ Exit matched: {ticker} at epoch {best_match['epoch']} (Δ={epoch_diff}s)")
        
        bid_top_price_600 = best_match['bid']
        ask_top_price_600 = best_match['ask']
        mid_price_600 = (bid_top_price_600 + ask_top_price_600) / 2.0
        
        # Update PNL CSV
        output_csv = f"pnl_{last_working_date}.csv"
        
        if not os.path.exists(output_csv):
            print(f"⚠️ PNL file not found: {output_csv}")
            return
        
        # Read with file locking
        try:
            if platform.system() != "Windows":
                import fcntl
                with open(output_csv, 'r') as f:
                    fcntl.flock(f.fileno(), fcntl.LOCK_SH)
                    pnl_df = pd.read_csv(f)
                    fcntl.flock(f.fileno(), fcntl.LOCK_UN)
            else:
                pnl_df = pd.read_csv(output_csv)
        except Exception as e:
            print(f"❌ Error reading CSV: {e}")
            return
        
        # Find matching entry
        mask = (
            (pnl_df['epoch.time'] == base_epoch) & 
            (pnl_df['ticker'] == ticker) & 
            (pnl_df['source_server'] == source_server)
        )
        
        if not mask.any():
            print(f"⚠️ No matching entry in PNL CSV for {ticker} @ epoch {base_epoch}")
            return
        
        # Update exit data
        pnl_df.loc[mask, 'bid_top_price_600'] = bid_top_price_600
        pnl_df.loc[mask, 'ask_top_price_600'] = ask_top_price_600
        pnl_df.loc[mask, 'mid_price_600'] = mid_price_600
        pnl_df.loc[mask, 'exit_data_available'] = True
        pnl_df.loc[mask, 'exit_epoch_found'] = best_match['epoch']
        pnl_df.loc[mask, 'exit_epoch_diff'] = epoch_diff
        
        # Recalculate PNL
        pnl_df['pnl'] = pnl_df.apply(calculate_pnl_row, axis=1)
        pnl_df['Cumulative PNL'] = pnl_df['pnl'].cumsum()
        
        # Write back
        try:
            if platform.system() != "Windows":
                import fcntl
                with open(output_csv, 'w') as f:
                    fcntl.flock(f.fileno(), fcntl.LOCK_EX)
                    pnl_df.to_csv(f, index=False)
                    fcntl.flock(f.fileno(), fcntl.LOCK_UN)
            else:
                pnl_df.to_csv(output_csv, index=False)
            
            # Update minute aggregation
            aggregate_minute_pnl(last_working_date)
            
        except Exception as e:
            print(f"❌ Error writing CSV: {e}")
            return
        
    except Exception as e:
        print(f"❌ Error in ExitFetch({ticker}): {e}")
        import traceback
        traceback.print_exc()


# ✅ BONUS: Add validation function to check exit timing quality
def validate_exit_timing_quality(date_str):
    """
    Analyze the quality of exit epoch matching for a given date.
    Useful for debugging and monitoring system health.
    """
    output_csv = f"pnl_{date_str}.csv"
    
    if not os.path.exists(output_csv):
        print(f"⚠️ No PNL file found: {output_csv}")
        return
    
    try:
        df = pd.read_csv(output_csv)
        
        if 'exit_epoch_diff' not in df.columns:
            print("ℹ️ Old PNL file format (no exit_epoch_diff column)")
            return
        
        completed = df[df['exit_data_available'] == True].copy()
        
        if completed.empty:
            print("ℹ️ No completed exits yet")
            return
        
        print(f"\n{'='*60}")
        print(f"📊 EXIT TIMING QUALITY REPORT FOR {date_str}")
        print(f"{'='*60}")
        
        print(f"\n✅ Completed exits: {len(completed)}/{len(df)} ({len(completed)/len(df)*100:.1f}%)")
        
        # Analyze timing accuracy
        perfect_matches = (completed['exit_epoch_diff'] == 0).sum()
        within_1s = (completed['exit_epoch_diff'] <= 1).sum()
        within_2s = (completed['exit_epoch_diff'] <= 2).sum()
        within_5s = (completed['exit_epoch_diff'] <= 5).sum()
        
        print(f"\n🎯 Exit Timing Accuracy:")
        print(f"   Exact match (0s):     {perfect_matches:4d} ({perfect_matches/len(completed)*100:5.1f}%)")
        print(f"   Within ±1s:           {within_1s:4d} ({within_1s/len(completed)*100:5.1f}%)")
        print(f"   Within ±2s:           {within_2s:4d} ({within_2s/len(completed)*100:5.1f}%)")
        print(f"   Within ±5s (fuzzy):   {within_5s:4d} ({within_5s/len(completed)*100:5.1f}%)")
        
        if len(completed) > within_5s:
            outliers = len(completed) - within_5s
            print(f"   ⚠️ Outliers (>5s):     {outliers:4d} ({outliers/len(completed)*100:5.1f}%)")
        
        # Show worst cases
        worst_cases = completed.nlargest(5, 'exit_epoch_diff')[['ticker', 'epoch.time', 'exit_epoch_diff']]
        if len(worst_cases) > 0:
            print(f"\n⚠️ Top 5 Worst Exit Matches:")
            for idx, row in worst_cases.iterrows():
                print(f"   {row['ticker']:10s} | Entry: {int(row['epoch.time'])} | Diff: {row['exit_epoch_diff']}s")
        
        print(f"\n{'='*60}\n")
        
    except Exception as e:
        print(f"❌ Error analyzing exit timing: {e}")
        import traceback
        traceback.print_exc()

# ---- SEQUENTIAL MINUTE-BY-MINUTE PROCESSING ----
def calculate_pnl_for_date(date_str, ssh_a, ssh_b, ssh_c, directory):
    global pnl_df, last_working_date, last_processed_epoch, deferred_exit_jobs, processed_minutes
    last_working_date = date_str
    
    ist = pytz.timezone('Asia/Kolkata')
    sim_mode = os.getenv("SIM_MODE") == "1"
    sim_date = os.getenv("SIM_DATE") or date_str
    start_time = ist.localize(datetime.strptime(f"{sim_date} 10:00", "%Y-%m-%d %H:%M"))
    end_time = ist.localize(datetime.strptime(f"{sim_date} 15:59", "%Y-%m-%d %H:%M"))

    if sim_mode:
        deferred_exit_jobs = []
        processed_minutes = 0
        
        print(f"\n{'='*70}")
        print(f"📊 SEQUENTIAL REAL-TIME SIMULATION FOR {sim_date}")
        print(f"   Processing: 10:00 to 15:59 (360 minutes)")
        print(f"   Exit delay: 10 minutes (like real trading)")
        print(f"{'='*70}\n")
        
        current_time = start_time
        total_minutes = 360
        
        # ✅ PROCESS EACH MINUTE SEQUENTIALLY
        while current_time <= end_time:
            minute_key = current_time.strftime("%Y-%m-%d %H:%M")
            processed_minutes += 1
            
            # 1. Process entry for this minute
            entry_fetch_job(minute_key, current_time)
            
            # 2. Process ANY exits that are due THIS minute
            exits_to_process = [
                job for job in deferred_exit_jobs 
                if job['process_at_minute'] == minute_key
            ]
            
            if exits_to_process:
                print(f"[{current_time.strftime('%H:%M')}] 📥 Entry: Processing | 🔁 Exits: {len(exits_to_process)} due")
                for exit_job in exits_to_process:
                    exit_fetch_job(
                        exit_job['base_epoch'],
                        exit_job['ticker'],
                        exit_job['source_server']
                    )
            else:
                # Only show entry processing (no exits due)
                if processed_minutes % 10 == 0 or processed_minutes <= 10:
                    print(f"[{current_time.strftime('%H:%M')}] 📥 Entry: Processing | 🔁 Exits: None due yet")
            
            # Progress update every 60 minutes
            if processed_minutes % 60 == 0:
                if pnl_df is not None and not pnl_df.empty:
                    completed = (pnl_df['exit_data_available'] == True).sum()
                    total_signals = len(pnl_df)
                    print(f"\n⏱️  Progress: {processed_minutes}/{total_minutes} minutes | Exits completed: {completed}/{total_signals}\n")
            
            current_time += timedelta(minutes=1)
        
        # ✅ FINAL EXITS (for last 10 minutes of trading)
        # These won't have been processed yet because their exit time is after 15:59
        remaining_exits = [
            job for job in deferred_exit_jobs
            if job['process_at_minute'] > end_time.strftime("%Y-%m-%d %H:%M")
        ]
        
        if remaining_exits:
            print(f"\n📊 Processing final {len(remaining_exits)} exits (after market close)...")
            for exit_job in remaining_exits:
                exit_fetch_job(
                    exit_job['base_epoch'],
                    exit_job['ticker'],
                    exit_job['source_server']
                )
            print(f"✅ Final exits complete\n")
    else:
        print(f"Live mode active")
        return pd.DataFrame()

    # ✅ FINAL REPORT
    print(f"\n{'='*70}")
    print(f"📊 SIMULATION RESULTS FOR {date_str}")
    print(f"{'='*70}\n")
    
    output_csv = f"pnl_{date_str}.csv"
    if os.path.exists(output_csv):
        pnl_df = pd.read_csv(output_csv)
        
        total_signals = len(pnl_df)
        completed = (pnl_df['exit_data_available'] == True).sum()
        missing = total_signals - completed
        
        print(f"📈 SIGNAL SUMMARY:")
        print(f"   Total signals: {total_signals:,}")
        print(f"   ✅ Completed: {completed:,} ({completed/total_signals*100:.1f}%)")
        print(f"   ⚠️  Missing exits: {missing:,} ({missing/total_signals*100:.1f}%)")
        
        if completed > 0:
            completed_df = pnl_df[pnl_df['exit_data_available'] == True]
            total_pnl = completed_df['pnl'].sum()
            winners = (completed_df['pnl'] > 0).sum()
            losers = (completed_df['pnl'] < 0).sum()
            win_rate = winners / completed * 100
            
            print(f"\n💰 PNL SUMMARY:")
            print(f"   Total PNL: ₹{total_pnl:,.2f}")
            print(f"   Winners: {winners:,} ({win_rate:.1f}%)")
            print(f"   Losers: {losers:,} ({100-win_rate:.1f}%)")
            print(f"   Avg per trade: ₹{total_pnl/completed:.2f}")
            
            # Best and worst
            best_trade = completed_df['pnl'].max()
            worst_trade = completed_df['pnl'].min()
            print(f"   Best trade: ₹{best_trade:,.2f}")
            print(f"   Worst trade: ₹{worst_trade:,.2f}")
        
        print(f"\n📁 Output files:")
        print(f"   - {output_csv}")
        if missing > 0:
            print(f"   - missing_exit_signals.csv")
        
        # ✅ ADD THESE 5 LINES
        print(f"\n📊 Generating minute-wise PNL aggregation...")
        aggregate_minute_pnl(date_str)
        minute_csv = f"minute_pnl_{date_str}.csv"
        if os.path.exists(minute_csv):
            print(f"   - {minute_csv}")
    
    print(f"\n{'='*70}\n")
    return pnl_df

# ---- ENQUEUE ENTRY JOB ----
def enqueue_entry_job(sim_now=None):
    
    ist = pytz.timezone("Asia/Kolkata")
    current_time = sim_now or datetime.now(ist)
    previous_minute_time = current_time - timedelta(minutes=1)

    # âœ… FIXED: Double-check replay mode status
    replay_active = (REPLAY_MODE and REPLAY_DATE is not None)
    
    if replay_active:
        previous_minute = f"{REPLAY_DATE} {previous_minute_time.strftime('%H:%M')}"
        print(f"[REPLAY MODE] Using date: {REPLAY_DATE}")
    else:
        # Use actual current date
        previous_minute = previous_minute_time.strftime("%Y-%m-%d %H:%M")
    
    print(f"[{current_time}] Enqueued EntryFetch for {previous_minute}")
    job_queue.put((entry_fetch_job, (previous_minute, sim_now)))

def process_pending_exits():
    """
    Process exits that were scheduled for the PREVIOUS minute.
    Runs at HH:MM:00, searches for exits due at HH:(MM-1):XX
    
    This ensures all signals from the previous minute have been 
    written to disk before we search for them.
    """
    global deferred_exit_jobs
    
    ist = pytz.timezone('Asia/Kolkata')
    current_time = datetime.now(ist)
    
    # ✅ CRITICAL: Look back 1 minute
    previous_minute = current_time - timedelta(minutes=1)
    target_minute_key = previous_minute.strftime("%Y-%m-%d %H:%M")
    
    # Find all exits scheduled for that minute
    exits_to_process = [
        job for job in deferred_exit_jobs 
        if job['process_at_minute'] == target_minute_key
    ]
    
    if exits_to_process:
        print(f"🔥 [{current_time.strftime('%H:%M:%S')}] Processing {len(exits_to_process)} exits from minute {target_minute_key}")
        
        for exit_job in exits_to_process:
            job_queue.put((exit_fetch_job, (
                exit_job['base_epoch'],
                exit_job['ticker'],
                exit_job['source_server']
            )))
        
        # Remove processed exits from queue
        deferred_exit_jobs = [
            job for job in deferred_exit_jobs 
            if job['process_at_minute'] != target_minute_key
        ]
        print(f"   ✅ Exits queued. Remaining deferred: {len(deferred_exit_jobs)}")
    else:
        # Only log during trading hours
        if 10 <= current_time.hour <= 16:
            print(f"ℹ️  [{current_time.strftime('%H:%M:%S')}] No exits due for minute {target_minute_key}")
# ---- SCHEDULER ----
scheduler = BackgroundScheduler(timezone='Asia/Kolkata')
scheduler.add_job(enqueue_entry_job, 'cron', hour='10-15', minute='*', second=0, timezone='Asia/Kolkata')
scheduler.add_job(process_pending_exits, 'cron', hour='10-16', minute='*', second=0, timezone='Asia/Kolkata')
scheduler.add_job(update_price_alerts, 'cron', hour='9-15', minute='0,10,20,30,40,50', timezone='Asia/Kolkata')
scheduler.add_job(job_wrapper_30min, 'cron', hour='10-15', minute='0,30', timezone='Asia/Kolkata')
scheduler.add_job(check_earnings_update_at_noon, 'cron', hour=12, minute=0, timezone='Asia/Kolkata',  id='earnings_noon_update')
print("✅ Scheduler: Added 12:00 earnings update job")
send_price_movement_alerts_to_chat()


## ---- MAIN ENTRY POINT ----
if __name__ == '__main__':
    import os
    import sys
    
    # ===== CONFIGURATION =====
    os.environ["SIM_MODE"] = "0"    #1= simulation, 0 = live
    os.environ["SIM_DATE"] = ""   # Date to simulate
    
    sim_mode = os.getenv("SIM_MODE") == "1"
    sim_date = os.getenv("SIM_DATE")

    # âœ… CRITICAL: Force clear replay settings
    if 'REPLAY_MODE' in os.environ:
        del os.environ['REPLAY_MODE']
    if 'REPLAY_DATE' in os.environ:
        del os.environ['REPLAY_DATE']
    
    print("âœ… Environment check:")
    print(f"   SIM_MODE: {os.getenv('SIM_MODE', 'Not set')}")
    print(f"   REPLAY_MODE: {os.getenv('REPLAY_MODE', 'Not set')}")
    print(f"   REPLAY_DATE: {os.getenv('REPLAY_DATE', 'Not set')}")
    
    if sim_mode:
        last_working_date = sim_date
        print(f"🔄 SIMULATION MODE: Processing {sim_date}")
    else:
        last_working_date = datetime.now().strftime("%Y-%m-%d")
        print(f"🔴 LIVE MODE: Today is {last_working_date}")
    
    directory = f'/home/estee/yantri/production/deployments/workspace/{last_working_date}/logs/signal_logs_15bps/'
    print(f"📂 Directory: {directory}")

    # ===== SSH CREDENTIALS =====
    host_a = '34.121.6.71'
    port_a = 22
    user_a = 'candidateserver'
    pem_file_a = os.getenv('pem_file_a')

    host_b = '182.71.59.100'
    port_b = 54003
    user_b = os.getenv('user_b')
    password_b = os.getenv('password_b')

    host_c = '182.71.59.100'
    port_c = 54004
    user_c = os.getenv('user_b')
    password_c = os.getenv('password_c')

    # ===== INITIALIZE SSH CONNECTIONS =====
    print("🔌 Connecting to servers...")
    ssh_a = connect_to_server_a(host_a, port_a, user_a, pem_file_a)
    ssh_b = connect_to_server_b(ssh_a, host_b, port_b, user_b, password_b)
    ssh_c = connect_to_server_c(ssh_a, host_c, port_c, user_b, password_c)
    print("✅ Connected to all servers\n")

    # ===== MORNING SETUP (LIVE MODE ONLY) =====
    if not sim_mode:
        print("=" * 60)
        print("🌅 MORNING SETUP - Sending Daily Reports")
        print("=" * 60)
        
        # 1. Scrape NSE earnings data
        print("\n📊 Scraping NSE earnings data...")
        try:
            run_nse_scraper_and_generate_csv()
            print("✅ NSE scraper complete")
        except Exception as e:
            print(f"❌ NSE scraper failed: {e}")
        
        # 2. Send overnight market summary (NIFTY + VIX)
        print("\n📈 Sending overnight market summary...")
        try:
            send_overnight_summary_to_chat()
            print("✅ Overnight summary sent")
        except Exception as e:
            print(f"❌ Failed to send overnight summary: {e}")
        
        # 3. Send earnings announcements
        print("\n📢 Sending earnings announcements...")
        try:
            send_earnings_announcement_to_chat(is_update=False)
            print("✅ Earnings announcements sent")
        except Exception as e:
            print(f"❌ Failed to send earnings: {e}")
        
        # 4. Initial price movement check
        print("\n💹 Running initial price movement check...")
        try:
            send_price_movement_alerts_to_chat() 
            print("✅ Initial price alerts sent")
        except Exception as e:
            print(f"❌ Failed to send price alerts: {e}")
        
        print("\n" + "=" * 60)
        print("✅ MORNING SETUP COMPLETE")
        print("=" * 60 + "\n")

    # ===== RESET EPOCH TRACKING =====
    last_processed_epoch = 0
    
    # ===== RUN SIMULATION OR LIVE MODE =====
    if sim_mode:
        print(f"\n{'=' * 60}")
        print(f"🎯 STARTING SIMULATION FOR {sim_date}")
        print(f"{'=' * 60}\n")
        
        # Run complete backtest (handles both entry and exit phases)
        pnl_df = calculate_pnl_for_date(last_working_date, ssh_a, ssh_b, ssh_c, directory)
        
        print(f"\n{'=' * 60}")
        print(f"✅ SIMULATION COMPLETE")
        print(f"{'=' * 60}\n")
        
        # Show results summary
        if pnl_df is not None and not pnl_df.empty:
            completed = (pnl_df['exit_data_available'] == True).sum()
            if completed > 0:
                total_pnl = pnl_df[pnl_df['exit_data_available'] == True]['pnl'].sum()
                print(f"📊 Quick Summary:")
                print(f"   Total PNL: ₹{total_pnl:,.2f}")
                print(f"   Signals with exits: {completed}/{len(pnl_df)}")
        
        print("\n📊 Check output files:")
        print(f"   - pnl_{sim_date}.csv")
        print(f"   - minute_pnl_{sim_date}.csv")
        print(f"   - missing_exit_signals.csv (if any)")
        
        # Exit after simulation (don't start Flask)
        print("\n✅ Simulation finished. Exiting.")
        sys.exit(0)
        
    else:
        # ===== LIVE MODE SETUP =====
        print("🚀 Starting live trading mode...\n")
        
        # âœ… Force reset replay globals
        REPLAY_MODE = False
        REPLAY_DATE = None
        print(f"âœ… Replay mode disabled: REPLAY_MODE={REPLAY_MODE}, REPLAY_DATE={REPLAY_DATE}\n")
    

        # Start scheduler for automated jobs
        print("⏰ Starting scheduler...")
        scheduler.start()
        print("✅ Scheduler started")
        print("   - Entry fetch: Every minute (10:00-15:59)")
        print("   - Price alerts: Every 10 minutes (09:00-15:50)")
        print("   - Trade reports: Hourly (11:00-15:00)\n")
        
        # Initial data preprocessing for web UI
        print("📊 Loading initial data for web UI...")
        keywords = ['BUY', 'SELL']
        ssh_login_and_process_data(ssh_a, ssh_b, ssh_c, directory, keywords)
        print("✅ Initial data loaded\n")
        
        print("=" * 60)
        print("🌐 STARTING FLASK WEB SERVER")
        print("=" * 60)
        print("📍 Registered Routes:")
        for rule in app.url_map.iter_rules():
            print(f"   {rule.endpoint:30s} {rule.rule}")
        print("=" * 60 + "\n")
        
        # Run Flask app (blocks here)
        app.run(debug=False, use_reloader=False, threaded=True)