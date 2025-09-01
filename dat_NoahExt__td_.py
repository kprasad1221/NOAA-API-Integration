import asyncio
import urllib.request
import urllib.parse
import json
import datetime
import ssl
import time
import traceback
from collections import deque
import time
import gc
import sys
import socket
import time
import gc

class NoahExt:
    def __init__(self, op):
        self.op = op
        
        # API Configuration
        self.base_url = "https://api.tidesandcurrents.noaa.gov/api/prod/datagetter"
        self.datum = "MLLW"
        self.units = "english"
        self.time_zone = "lst_ldt"
        self.format = "json"
        
        # Rate Limiting
        self._request_timestamps = deque(maxlen=100)  # Reduced from 1000
        self.initial_delay = 0.3
        self.current_delay = self.initial_delay
        self.max_delay = 2.0
        self.window_size = 60
        
        # SSL Configuration
        self.ssl_context = ssl.create_default_context()
        self.ssl_context.check_hostname = False
        self.ssl_context.verify_mode = ssl.CERT_NONE

        # attributes for connection tracking
        self.connection_check_interval = 300  # Check connection every 5 minutes
        self.last_connection_check = 0
        self.consecutive_failures = 0
        self.max_failures_before_failover = 3

        
        # Regular Station Configuration
        self.stations = [
            {
                "name": "Virginia Key",
                "id": "8723214",
                "location": "Miami, FL",
                "coordinates": (25.7617, -80.1918),
                "type": "regular"
            },
            {
                "name": "Port Everglades",
                "id": "8722956",
                "location": "Port Everglades, FL",
                "coordinates": (26.086, -80.116),
                "type": "regular"
            },
            {
                "name": "Islamorada",
                "id": "8723970",
                "location": "Islamorada, FL",
                "coordinates": (24.9236, -80.6272),
                "type": "regular"
            }
        ]

        # PORTS Station Configuration
        self.ports_stations = [
            {
                "name": "Miami LBM",
                "id": "mi0201",
                "type": "ports",
                "location": "Miami, FL",
                "bin": "1"
            },
            {
                "name": "Miami LB1",
                "id": "mi0101",
                "type": "ports",
                "location": "Miami, FL",
                "bin": "1"
            },
            {
                "name": "Miami LB2",
                "id": "mi0301",
                "type": "ports",
                "location": "Miami, FL",
                "bin": "1"
            }
        ]
        
        # Products Configuration
        self.products = {
            "regular": {
                "water_level": {
                    "name": "Water Level",
                    "requires_datum": True
                },
                "air_temperature": {
                    "name": "Air Temperature",
                    "requires_datum": False
                },
                "water_temperature": {
                    "name": "Water Temperature",
                    "requires_datum": False
                },
                "wind": {
                    "name": "Wind",
                    "requires_datum": False
                }
            },
            "ports": {
                "currents": {
                    "name": "Currents",
                    "requires_datum": False,
                    "requires_bin": True
                }
            }
        }

    def add_request_timestamp(self):
        now = time.time()
        self._request_timestamps.append(now)
        cutoff = now - self.window_size
        while self._request_timestamps and self._request_timestamps[0] < cutoff:
            self._request_timestamps.popleft()

    def adjust_delay(self, success=True):
        if success:
            if self.current_delay > self.initial_delay:
                self.current_delay = max(self.initial_delay, self.current_delay - 0.1)
        else:
            self.current_delay = min(self.max_delay, self.current_delay + 0.1)

    def filter_timestamps(self, cell_value, filter_type="last_day"):
        """
        Determines if a timestamp cell value should be included in filtered results
        based on historical data and time of day.
        
        Args:
            cell_value: The cell value (could be td.Cell or string)
            filter_type (str): Type of filter - "last_day", "last_week", or "last_month"
            
        Returns:
            bool: True if row timestamp should be included, False otherwise
        """
        import datetime
        import re
        
        try:
            # Convert cell value to string if it's a TD cell
            if hasattr(cell_value, 'val'):
                row_timestamp_str = str(cell_value.val)
                # Get the parent table
                input_table = cell_value.owner
            else:
                row_timestamp_str = str(cell_value)
                # No owner means we can't determine input_table directly
                input_table = None
            
            # Check if this is a header row or other non-timestamp value
            if not re.match(r'^\d{4}-\d{2}-\d{2} \d{2}:\d{2}$', row_timestamp_str):
                return False
            
            # Parse the row timestamp
            row_timestamp = datetime.datetime.strptime(row_timestamp_str, "%Y-%m-%d %H:%M")
            
            # Get current time of day only
            now = datetime.datetime.now()
            current_hour = now.hour
            current_minute = now.minute
            
            # Get the row time components
            row_hour = row_timestamp.hour
            row_minute = row_timestamp.minute
            
            # Convert to total minutes for easier comparison
            current_minutes_total = current_hour * 60 + current_minute
            row_minutes_total = row_hour * 60 + row_minute
            
            # For the timestamp being processed, include it if its time is >= current time
            return row_minutes_total >= current_minutes_total
            
        except Exception as e:
            if "timestamp" not in str(cell_value):
                print(f"Error filtering timestamp: {str(e)} for value: {cell_value}")
            return False

    def _build_api_params(self, station_info, product_type, start_date, end_date):
        """Build API parameters for historical data requests"""
        params = {
            'begin_date': start_date.strftime('%Y%m%d'),
            'end_date': end_date.strftime('%Y%m%d'),
            'station': station_info['id'],
            'units': self.units,
            'time_zone': self.time_zone,
            'format': self.format,
            'interval': 'h'  # Hourly for historical data
        }
        
        if product_type == 'ports':
            params['product'] = 'currents'
            params['bin'] = station_info.get('bin', '1')
        else:
            # Regular station parameters will be added per-product
            pass
            
        return params

    async def verify_connection(self):
           """
           Enhanced connection verification that checks both internet connectivity
           and NOAA API accessibility
           """
           try:
               # First check basic internet connectivity
               internet_available = await self.check_internet_connection()
               if not internet_available:
                   print("Internet connectivity check failed")

                   return False

               # Then verify NOAA API accessibility with a simple request
               test_params = {
                   'date': 'latest',
                   'station': '8723214',  # Virginia Key station
                   'product': 'water_level',
                   'datum': 'MLLW',
                   'units': 'english',
                   'time_zone': 'lst_ldt',
                   'format': 'json'
               }
               
               url = f"{self.base_url}?{urllib.parse.urlencode(test_params)}"
               success, _ = await self.make_api_request(url)
               
               if not success:
                   print("NOAA API accessibility check failed")
                   return False
                   
               return True
               
           except Exception as e:
               print(f"Connection verification error: {str(e)}")
               return False

    def _process_historical_record(self, record, product_type):
        """Process historical data records with validation"""
        if not record or 't' not in record:
            return None
            
        base_record = {
            "timestamp": record['t'],
            "flags": record.get('f', 'N/A')
        }
        
        try:
            if product_type == 'ports':
                if all(k in record for k in ['s', 'd']):
                    return {
                        **base_record,
                        "speed": str(float(record['s'])),
                        "direction": str(float(record['d'])),
                        "bin": record.get('b', '1')
                    }
            else:
                if 'v' in record:
                    return {
                        **base_record,
                        "value": str(float(record['v']))
                    }
                elif all(k in record for k in ['s', 'd', 'g']):  # Wind data
                    return {
                        **base_record,
                        "speed": str(float(record['s'])),
                        "direction": str(float(record['d'])),
                        "gust": str(float(record['g']))
                    }
        except (ValueError, TypeError):
            return None
            
        return None

    async def make_api_request(self, url):
        response = None
        try:
            #print(f"\nMaking API request to: {url}")
            await asyncio.sleep(self.current_delay)
            request = urllib.request.Request(
                url,
                headers={
                    'User-Agent': 'TouchDesigner NOAA Data Collector',
                    'Accept': 'application/json'
                }
            )
            
            #print("Sending request...")
            response = await asyncio.get_event_loop().run_in_executor(
                None,
                lambda: urllib.request.urlopen(request, context=self.ssl_context, timeout=30)
            )
            
            raw_data = response.read()
            status_code = response.status
            response.close()
            response = None
            
            self.add_request_timestamp()
            self.adjust_delay(True)
            
           # print(f"Request successful with status code: {status_code}")
            
            try:
                parsed_data = json.loads(raw_data.decode('utf-8'))
                return True, parsed_data
            except json.JSONDecodeError as json_err:
                #print(f"Failed to parse JSON response: {str(json_err)}")
                return False, None
                
        except Exception as e:
           # print(f"Error in API request: {str(e)}")
            self.adjust_delay(False)
            return False, None
            
        finally:
            if response is not None:
                try:
                    response.close()
                except:
                    pass

    async def check_internet_connection(self):
        """Check internet connectivity with proper async handling"""
        test_urls = [
            "https://8.8.8.8",  # Google DNS
            "https://1.1.1.1",  # Cloudflare DNS
            self.base_url       # NOAA API endpoint
        ]
        
        for url in test_urls:
            try:
                if url.startswith("https://"):
                    host = url.split("://")[1].split("/")[0]
                    try:
                        loop = asyncio.get_event_loop()
                        await loop.run_in_executor(
                            None,
                            lambda: socket.create_connection((host, 443), timeout=2)
                        )
                        op('Internet_Status').par.value0 = 1
                        return True
                    except OSError:
                        continue
                
                request = urllib.request.Request(
                    url,
                    headers={'User-Agent': 'TouchDesigner NOAA Data Collector'}
                )
                
                response = await asyncio.get_event_loop().run_in_executor(
                    None,
                    lambda: urllib.request.urlopen(request, context=self.ssl_context, timeout=2)
                )
                
                if response.status == 200:
                    op('Internet_Status').par.value0 = 0
                    return True
                    
            except Exception as e:
                print(f"Connection test error for {url}: {str(e)}")
                continue
        
        print("All connection tests failed")
        op('Internet_Status').par.value0 = 0
        return False

    def validate_station_data(self, data, station_type):
        """
        Validates if the data received from NOAA API is valid and contains required values.
        Returns True if data is valid, False otherwise.
        
        Args:
            data: List of data entries from the API
            station_type: 'regular' or 'ports' to determine validation rules
        """
        if not data or len(data) == 0:
            print("Empty data received")
            return False
        
        # Check if we have at least one complete entry with required fields
        valid_entries = 0
        required_fields = {
            'regular': {
                'timestamp': True,
                'value': False,  # Not all products have a value field
                'speed': False,  # Only wind has speed
                'direction': False  # Only wind has direction
            },
            'ports': {
                'timestamp': True,
                'speed': True,
                'direction': True
            }
        }
        
        # Count number of valid entries
        for entry in data:
            # Every entry must have a valid timestamp
            if 'timestamp' not in entry or not entry['timestamp'] or entry['timestamp'] == 'N/A':
                continue
                
            is_valid = True
            # For regular stations with wind data
            if station_type == 'regular' and entry.get('product') == 'wind':
                # Wind entries must have speed and direction
                if ('speed' not in entry or not entry['speed'] or entry['speed'] == 'N/A' or
                    'direction' not in entry or not entry['direction'] or entry['direction'] == 'N/A'):
                    is_valid = False
            # For regular stations with other data types
            elif station_type == 'regular' and entry.get('product') != 'wind':
                # Other entries must have a value
                if 'value' not in entry or not entry['value'] or entry['value'] == 'N/A':
                    is_valid = False
            # For PORTS stations
            elif station_type == 'ports':
                # PORTS entries must have speed and direction
                if ('speed' not in entry or not entry['speed'] or entry['speed'] == 'N/A' or
                    'direction' not in entry or not entry['direction'] or entry['direction'] == 'N/A'):
                    is_valid = False
                    
            if is_valid:
                valid_entries += 1
        
        # Require at least 2 valid entries
        return valid_entries > 1

    async def fetch_recent_regular_data(self, station_info, product, num_entries=3):
        try:
            params = {
                'range': '1',  # Last hour
                'station': station_info['id'],
                'product': product,
                'units': self.units,
                'time_zone': self.time_zone,
                'format': self.format,
                'interval': '6'
            }
            
            if self.products['regular'][product].get('requires_datum'):
                params['datum'] = self.datum
            
            url = f"{self.base_url}?{urllib.parse.urlencode(params)}"
            success, data = await self.make_api_request(url)
            
            if success and data and 'data' in data:
                # Get the last num_entries records
                raw_records = data['data'][-num_entries:]
                data['data'] = None
                data = None
                
                processed_records = []
                for entry in raw_records:
                    if product == 'wind':
                        if all(k in entry for k in ['s', 'd', 'g']):
                            processed_records.append({
                                "timestamp": entry.get('t', 'N/A'),
                                "speed": entry.get('s', 'N/A'),
                                "direction": entry.get('d', 'N/A'),
                                "gust": entry.get('g', 'N/A'),
                                "flags": entry.get('f', 'N/A'),
                                "station": station_info['id'],
                                "station_name": station_info['name'],
                                "product": product
                            })
                    else:
                        value = entry.get('v')
                        if value and value != "":
                            processed_records.append({
                                "timestamp": entry.get('t', 'N/A'),
                                "value": value,
                                "flags": entry.get('f', 'N/A'),
                                "station": station_info['id'],
                                "station_name": station_info['name'],
                                "product": product
                            })
                
                return processed_records

            return []
                
        except Exception as e:
            return []

    async def fetch_recent_ports_data(self, station_info, num_entries=3):
        try:
            params = {
                'range': '1',  # Last hour
                'station': station_info['id'],
                'product': 'currents',
                'units': self.units,
                'time_zone': self.time_zone,
                'format': self.format,
                'interval': '6',
                'bin': station_info['bin']
            }
            
            url = f"{self.base_url}?{urllib.parse.urlencode(params)}"
            success, data = await self.make_api_request(url)
            
            if success and data and 'data' in data:
                # Get the last num_entries records
                raw_records = data['data'][-num_entries:]
                data['data'] = None
                data = None
                
                processed_records = []
                for entry in raw_records:
                    if all(k in entry for k in ['s', 'd']):
                        processed_records.append({
                            "timestamp": entry.get('t', 'N/A'),
                            "speed": entry.get('s', 'N/A'),
                            "direction": entry.get('d', 'N/A'),
                            "bin": station_info['bin'],
                            "flags": entry.get('f', 'N/A'),
                            "station": station_info['id'],
                            "station_name": station_info['name'],
                            "product": "currents"
                        })
                
                return processed_records
                
            return []
                
        except Exception as e:
            traceback.print_exc()
            return []

    async def initialize_table(self, station_info, product_type='regular'):
        """
        Initialize a single table with data in both rows from the start.
        """
        try:
            station_name = station_info['name']
            base_op = getattr(op, station_name.replace(' ', '_'))
            table_name = f"{station_name.replace(' ', '_')}_Live_Data"
            live_table = base_op.op(table_name)
            
            if not live_table:
                print(f"Table {table_name} not found")
                return False
                
            # Fetch initial data for both rows
            initial_data = await self.fetch_initial_data(station_info, product_type)
            
            if not initial_data or len(initial_data) == 0:
                print(f"Could not get initial data for {station_name}")
                return False
                
            # Clear the table
            live_table.clear()
            
            # Add header based on product type
            if product_type == 'regular':
                live_table.appendRow(['timestamp', 'air_temperature', 'water_level', 'water_temperature', 
                                    'wind_speed', 'wind_direction', 'wind_gust'])
            else:
                live_table.appendRow(['timestamp', 'current_speed', 'current_direction', 'bin'])
                
            # Add two rows with initial data
            for i, data_entry in enumerate(initial_data[:2]):
                if product_type == 'regular':
                    live_table.appendRow([
                        data_entry.get('timestamp', ''),
                        data_entry.get('air_temperature', ''),
                        data_entry.get('water_level', ''),
                        data_entry.get('water_temperature', ''),
                        data_entry.get('wind_speed', ''),
                        data_entry.get('wind_direction', ''),
                        data_entry.get('wind_gust', '')
                    ])
                else:
                    live_table.appendRow([
                        data_entry.get('timestamp', ''),
                        data_entry.get('current_speed', ''),
                        data_entry.get('current_direction', ''),
                        data_entry.get('bin', '')
                    ])

            print(f"Initialized {table_name} with data in both rows")
            return True
            
        except Exception as e:
            print(f"Error initializing table: {str(e)}")
            return False

    async def fetch_initial_data(self, station_info, product_type='regular'):
        """
        Fetches complete data entries for two different timestamps to initially populate the table.
        Ensures we get two different timestamps with complete data.
        """
        all_entries = []
        try:
            if product_type == 'regular':
                # Get data for all products with extra entries to ensure we have enough
                for product in self.products['regular'].keys():
                    recent_data = await self.fetch_recent_regular_data(station_info, product, 8)  # Get more entries to ensure variety
                    if recent_data:
                        all_entries.extend(recent_data)
            else:
                # Get PORTS data
                recent_data = await self.fetch_recent_ports_data(station_info, 8)  # Get more entries to ensure variety
                if recent_data:
                    all_entries.extend(recent_data)
                    
            if not all_entries:
                return []
                
            # Group entries by timestamp
            by_timestamp = {}
            for entry in all_entries:
                timestamp = entry.get('timestamp')
                if not timestamp:
                    continue
                    
                if timestamp not in by_timestamp:
                    by_timestamp[timestamp] = {
                        'timestamp': timestamp
                    }
                    
                if product_type == 'regular':
                    product = entry.get('product')
                    if product == 'air_temperature':
                        by_timestamp[timestamp]['air_temperature'] = entry.get('value', '')
                    elif product == 'water_level':
                        by_timestamp[timestamp]['water_level'] = entry.get('value', '')
                    elif product == 'water_temperature':
                        by_timestamp[timestamp]['water_temperature'] = entry.get('value', '')
                    elif product == 'wind':
                        by_timestamp[timestamp]['wind_speed'] = entry.get('speed', '')
                        by_timestamp[timestamp]['wind_direction'] = entry.get('direction', '')
                        by_timestamp[timestamp]['wind_gust'] = entry.get('gust', '')
                else:
                    by_timestamp[timestamp]['current_speed'] = entry.get('speed', '')
                    by_timestamp[timestamp]['current_direction'] = entry.get('direction', '')
                    by_timestamp[timestamp]['bin'] = entry.get('bin', '')
            
            # Check for complete entries
            complete_entries = []
            for timestamp, data in by_timestamp.items():
                is_complete = True
                if product_type == 'regular':
                    required_fields = ['air_temperature', 'water_level', 'water_temperature', 'wind_speed', 'wind_direction']
                    for field in required_fields:
                        if field not in data or not data[field]:
                            is_complete = False
                            break
                else:
                    required_fields = ['current_speed', 'current_direction']
                    for field in required_fields:
                        if field not in data or not data[field]:
                            is_complete = False
                            break
                            
                if is_complete:
                    complete_entries.append(data)
            
            # Sort by timestamp (newest first)
            complete_entries.sort(key=lambda x: x['timestamp'], reverse=True)
            
            # Return the two most recent entries with different timestamps
            result = []
            seen_timestamps = set()
            
            for entry in complete_entries:
                if entry['timestamp'] not in seen_timestamps:
                    seen_timestamps.add(entry['timestamp'])
                    result.append(entry)
                    if len(result) >= 2:
                        break
            
            # If we couldn't get 2 different timestamps, duplicate the first with a warning
            if len(result) == 1:
                print("WARNING: Could only find one complete data entry. Duplicating it for initialization.")
                result.append(result[0].copy())
            elif len(result) == 0:
                print("ERROR: Could not find any complete data entries for initialization.")
                
            # Sort by timestamp (oldest first)
            result.sort(key=lambda x: x['timestamp'])
            return result
            
        except Exception as e:
            print(f"Error fetching initial data: {str(e)}")
            return []

    async def update_regular_stations(self):
        """Updates live data from NOAA API for regular stations only."""
        if hasattr(self, '_regular_update_running') and self._regular_update_running:
            print("Regular station update already in progress, skipping...")
            current_time = time.strftime("%Y-%m-%d %H:%M:%S")
            parent.noah.op('fifo1').appendRow(f"{current_time} Regular station update already in progress, skipping...")
            return "Update already in progress"

        try:
            self._regular_update_running = True
            all_new_data = {}
            critical_success = {'Virginia Key': False}
            
            # Track both connection success and data validity for critical stations
            critical_connection = {'Virginia Key': False}
            critical_data_valid = {'Virginia Key': False}

            # Process regular stations
            print("\nProcessing Regular Stations")
            for station in self.stations:
                station_data = []
                for product in self.products['regular'].keys():
                    # Get more entries to ensure we have complete data
                    recent_data = await self.fetch_recent_regular_data(station, product, 8)
                    if recent_data:
                        station_data.extend(recent_data)
                        if station['name'] == 'Virginia Key':
                            critical_connection['Virginia Key'] = True
                            
                if station_data:
                    all_new_data[station['name']] = station_data
                    if station['name'] == 'Virginia Key':
                        # Validate Virginia Key data quality
                        is_valid = self.validate_station_data(station_data, 'regular')
                        critical_data_valid['Virginia Key'] = is_valid
                        critical_success['Virginia Key'] = is_valid
                        print(f"Virginia Key data fetch: Connection={critical_connection['Virginia Key']}, Valid Data={critical_data_valid['Virginia Key']}")
                        if not is_valid:
                            print("Virginia Key data validation failed")
                            current_time = time.strftime("%Y-%m-%d %H:%M:%S")
                            parent.noah.op('fifo1').appendRow(f"{current_time} Virginia Key data validation failed - received invalid/empty data")

            # Enhanced diagnostic logging for critical stations
            for station in ['Virginia Key']:
                if critical_connection[station] and not critical_data_valid[station]:
                    print(f"WARNING: {station} connected but returned invalid data")
                    current_time = time.strftime("%Y-%m-%d %H:%M:%S")
                    parent.noah.op('fifo1').appendRow(f"{current_time} WARNING: {station} connected but returned invalid data")

            # Check critical station status (connection AND valid data)
            if not critical_success['Virginia Key']:
                print("Virginia Key failed - maintaining/entering failover")
                current_time = time.strftime("%Y-%m-%d %H:%M:%S")
                parent.noah.op('fifo1').appendRow(current_time + " Virginia Key failed - maintaining/entering failover")
                parent.noah.op('Failover_Mode_Active').par.value0 = 1
                op('Internet_Status').par.value0 = 0
                return False

            # Critical station succeeded - continue with updates
            print("Virginia Key successful with valid data - proceeding with updates")
            current_time = time.strftime("%Y-%m-%d %H:%M:%S")
            parent.noah.op('fifo1').appendRow(current_time + " Virginia Key successful with valid data - proceeding with updates")
            
            # Update TouchDesigner tables
            print("\nUpdating Regular Station Tables")

            # Get the currently selected station from the UI
            selected_station = parent.noah.par.Station.eval()
            print(f"\nCurrent station selected in UI: {selected_station}")
            
            if not selected_station:
                print("No station selected in UI, skipping update")
                return True
                
            # Only find entries for the selected station
            all_newest_entries = []
            
            # Check if we have data for the selected station
            if selected_station in all_new_data:
                station_name = selected_station
                data_entries = all_new_data[station_name]
                
                try:
                    base_op = getattr(op, station_name.replace(' ', '_'))
                    table_name = f"{station_name.replace(' ', '_')}_Live_Data"
                    live_table = base_op.op(table_name)

                    # Process timestamps the same way as before
                    by_timestamp = {}
                    for entry in data_entries:
                        timestamp = entry.get('timestamp')
                        if not timestamp:
                            continue
                            
                        if timestamp not in by_timestamp:
                            by_timestamp[timestamp] = {
                                'timestamp': timestamp,
                                'air_temperature': '',
                                'water_level': '',
                                'water_temperature': '',
                                'wind_speed': '',
                                'wind_direction': '',
                                'wind_gust': ''
                            }
                            
                        product = entry.get('product')
                        if product == 'air_temperature':
                            by_timestamp[timestamp]['air_temperature'] = entry.get('value', '')
                        elif product == 'water_level':
                            by_timestamp[timestamp]['water_level'] = entry.get('value', '')
                        elif product == 'water_temperature':
                            by_timestamp[timestamp]['water_temperature'] = entry.get('value', '')
                        elif product == 'wind':
                            by_timestamp[timestamp]['wind_speed'] = entry.get('speed', '')
                            by_timestamp[timestamp]['wind_direction'] = entry.get('direction', '')
                            by_timestamp[timestamp]['wind_gust'] = entry.get('gust', '')

                    # Find complete entries - first try with strict requirements
                    complete_entries = []
                    for timestamp, data in by_timestamp.items():
                        is_complete = True
                        required_fields = ['air_temperature', 'water_level', 'water_temperature', 'wind_speed', 'wind_direction']
                        for field in required_fields:
                            if field not in data or not data[field]:
                                is_complete = False
                                break
                                
                        if is_complete:
                            complete_entries.append(data)
                    
                    # If no complete entries, try with relaxed requirements
                    if not complete_entries and by_timestamp:
                        print(f"No completely filled entries found for {station_name}, trying with partial data...")
                        # Sort timestamps newest first
                        timestamps = sorted(by_timestamp.keys(), reverse=True)
                        
                        # Try to get the newest timestamp that has at least water_level data
                        for timestamp in timestamps:
                            data = by_timestamp[timestamp]
                            essential_count = 0
                            
                            # Check for essential fields
                            if 'water_level' in data and data['water_level']:
                                essential_count += 1
                            if 'wind_speed' in data and data['wind_speed'] and 'wind_direction' in data and data['wind_direction']:
                                essential_count += 1
                            
                            # If we have at least water level OR wind data, use it
                            if essential_count > 0:
                                print(f"Using partial data for timestamp {timestamp} (has {essential_count} essential fields)")
                                complete_entries.append(data)
                                break
                                
                        if not complete_entries:
                            print(f"No usable data found for {station_name}")
                            
                    # Sort by timestamp (newest first)
                    complete_entries.sort(key=lambda x: x['timestamp'], reverse=True)
                    
                    # Get the newest entry with usable data
                    if not complete_entries:
                        print(f"No usable data entries found for {station_name}")
                    else:
                        newest_entry = complete_entries[0]
                        newest_timestamp = newest_entry['timestamp']
                        
                        # Check if this timestamp is already in the table
                        existing_timestamps = set()
                        for row in range(1, 3):
                            ts = live_table[row, 0].val
                            if ts:
                                existing_timestamps.add(ts)
                        
                        # Skip if newest entry timestamp is already in table
                        if newest_timestamp in existing_timestamps:
                            print(f"Timestamp {newest_timestamp} already in table {table_name}, skipping update")
                        else:
                            # Add the newest entry to our candidate list
                            all_newest_entries.append({
                                'station_name': station_name,
                                'timestamp': newest_timestamp,
                                'entry': newest_entry
                            })

                except Exception as e:
                    print(f"Error processing station {station_name}: {str(e)}")
                    traceback.print_exc()
            else:
                print(f"No data available for selected station {selected_station}")
                return True
            
            # No updates needed if no new data found
            if not all_newest_entries:
                print("No new data found for selected station, skipping update")
                return True
            
            # We only have one entry if any - from the selected station
            newest_entry_info = all_newest_entries[0]
            newest_station = newest_entry_info['station_name']
            newest_timestamp = newest_entry_info['timestamp']
            newest_entry = newest_entry_info['entry']
            
            print(f"\nSelected newest data from station: {newest_station}, timestamp: {newest_timestamp}")
            
            # Now find the oldest row in the selected station's table
            oldest_row = None
            oldest_timestamp = None
            oldest_table = None  # Add this variable
            
            # We only have one table to check - the selected station
            try:
                base_op = getattr(op, selected_station.replace(' ', '_'))
                table_name = f"{selected_station.replace(' ', '_')}_Live_Data"
                live_table = base_op.op(table_name)
                oldest_table = live_table  # Set it to the selected station's table
                
                # Get timestamps from both rows
                for row in range(1, 3):
                    try:
                        ts = live_table[row, 0].val
                        if ts and ts.strip():
                            # Check if this timestamp is older than our current oldest
                            if oldest_timestamp is None or ts < oldest_timestamp:
                                oldest_timestamp = ts
                                oldest_row = row
                                print(f"Found older timestamp: {ts} in {selected_station} row {row}")
                    except Exception as e:
                        print(f"Error reading timestamp from {selected_station} row {row}: {str(e)}")
            except Exception as e:
                print(f"Error checking timestamps for {selected_station}: {str(e)}")
            
            # Double check we found a valid row to update
            print(f"Selected row for update: station={selected_station}, row={oldest_row}, timestamp={oldest_timestamp}")
                    
            # If we found a row with an older timestamp, update it
            if oldest_row and oldest_table:  # Check both conditions
                print(f"Updating row {oldest_row} in {selected_station} table with data from {newest_timestamp} (replacing {oldest_timestamp})")
                
                # Store original values for verification
                original_values = []
                for c in range(7):  # 7 columns in regular tables
                    original_values.append(oldest_table[oldest_row, c].val)
                
                # Force update with new values - use direct cell assignment
                try:
                    oldest_table[oldest_row, 0] = newest_entry.get('timestamp', '')
                    oldest_table[oldest_row, 1] = newest_entry.get('air_temperature', '')
                    oldest_table[oldest_row, 2] = newest_entry.get('water_level', '')
                    oldest_table[oldest_row, 3] = newest_entry.get('water_temperature', '')
                    oldest_table[oldest_row, 4] = newest_entry.get('wind_speed', '')
                    oldest_table[oldest_row, 5] = newest_entry.get('wind_direction', '')
                    oldest_table[oldest_row, 6] = newest_entry.get('wind_gust', '')
                    
                    # Verify values were actually changed
                    print(f"REGULAR UPDATE VERIFICATION:")
                    print(f"  Column 0: {original_values[0]} -> {oldest_table[oldest_row, 0].val}")
                    print(f"  Column 1: {original_values[1]} -> {oldest_table[oldest_row, 1].val}")
                    print(f"  Column 2: {original_values[2]} -> {oldest_table[oldest_row, 2].val}")
                    print(f"  Column 3: {original_values[3]} -> {oldest_table[oldest_row, 3].val}")
                    print(f"  Column 4: {original_values[4]} -> {oldest_table[oldest_row, 4].val}")
                    print(f"  Column 5: {original_values[5]} -> {oldest_table[oldest_row, 5].val}")
                    print(f"  Column 6: {original_values[6]} -> {oldest_table[oldest_row, 6].val}")
                except Exception as e:
                    print(f"ERROR UPDATING TABLE: {e}")
                    traceback.print_exc()
                
                # Force a cook on the table to ensure updates are processed
                oldest_table.cook(force=True)
                
                # Set AB_State based on which row was updated - CRITICAL FOR DISPLAY UPDATE
                if oldest_row == 1:
                    parent.noah.op('AB_State').par.value0 = 1
                    print(f"Set AB_State.value0 to 1")
                elif oldest_row == 2:
                    parent.noah.op('AB_State').par.value0 = 0
                    print(f"Set AB_State.value0 to 0")

                # Also update the base_op for the correct station
                try:
                    base_op = getattr(op, selected_station.replace(' ', '_'))
                    # Start timer - CRITICAL LINE THAT MUST BE KEPT
                    parent.noah.par.Startstationtimer.pulse()
                    print(f"Pulsed Startstationtimer")
                        
                    print(f"Updated row {oldest_row} in {selected_station} table, set AB_State to {parent.noah.op('AB_State').par.value0}")
                    
                    # Only one update performed successfully
                    print("Regular station update complete - only one row updated")
                except Exception as e:
                    print(f"ERROR ACCESSING BASE_OP: {e}")
                    traceback.print_exc()
            else:
                print("No suitable row found to update")

            # If we made it here, the critical station succeeded
            return True

        except Exception as e:
            print(f"Error in update_regular_stations: {str(e)}")
            traceback.print_exc()
            parent.noah.op('Failover_Mode_Active').par.value0 = 1
            return False

        finally:
            self._regular_update_running = False
            if 'all_new_data' in locals():
                all_new_data.clear()
                all_new_data = None

    async def update_ports_stations(self):
        """Updates live data from NOAA API for PORTS stations only."""
        if hasattr(self, '_ports_update_running') and self._ports_update_running:
            print("PORTS station update already in progress, skipping...")
            current_time = time.strftime("%Y-%m-%d %H:%M:%S")
            parent.noah.op('fifo1').appendRow(f"{current_time} PORTS station update already in progress, skipping...")
            return "Update already in progress"

        try:
            self._ports_update_running = True
            all_new_data = {}
            critical_success = {'Miami LBM': False}
            
            # Track both connection success and data validity for critical stations
            critical_connection = {'Miami LBM': False}
            critical_data_valid = {'Miami LBM': False}

            # Process PORTS stations
            print("\nProcessing PORTS Stations")
            for station in self.ports_stations:
                # Get more entries to ensure we have complete data
                currents_data = await self.fetch_recent_ports_data(station, 8)
                if currents_data:
                    all_new_data[station['name']] = currents_data
                    if station['name'] == 'Miami LBM':
                        critical_connection['Miami LBM'] = True
                        # Validate Miami LBM data quality
                        is_valid = self.validate_station_data(currents_data, 'ports')
                        critical_data_valid['Miami LBM'] = is_valid
                        critical_success['Miami LBM'] = is_valid
                        print(f"Miami LBM data fetch: Connection={critical_connection['Miami LBM']}, Valid Data={critical_data_valid['Miami LBM']}")
                        if not is_valid:
                            print("Miami LBM data validation failed")
                            current_time = time.strftime("%Y-%m-%d %H:%M:%S")
                            parent.noah.op('fifo1').appendRow(f"{current_time} Miami LBM data validation failed - received invalid/empty data")

            # Enhanced diagnostic logging for critical stations
            if critical_connection['Miami LBM'] and not critical_data_valid['Miami LBM']:
                print(f"WARNING: Miami LBM connected but returned invalid data")
                current_time = time.strftime("%Y-%m-%d %H:%M:%S")
                parent.noah.op('fifo1').appendRow(f"{current_time} WARNING: Miami LBM connected but returned invalid data")

            # Check critical station status (connection AND valid data)
            if not critical_success['Miami LBM']:
                print("Miami LBM failed - maintaining/entering failover")
                current_time = time.strftime("%Y-%m-%d %H:%M:%S")
                parent.noah.op('fifo1').appendRow(current_time + " Miami LBM failed - maintaining/entering failover")
                parent.noah.op('Failover_Mode_Active').par.value0 = 1
                op('Internet_Status').par.value0 = 0
                return False

            # Critical station succeeded - continue with updates
            print("Miami LBM successful with valid data - proceeding with updates")
            current_time = time.strftime("%Y-%m-%d %H:%M:%S")
            parent.noah.op('fifo1').appendRow(current_time + " Miami LBM successful with valid data - proceeding with updates")
            
            # Update TouchDesigner tables
            print("\nUpdating PORTS Station Tables")

            # Get the currently selected port from the UI
            selected_port = parent.noah.par.Port.eval()
            print(f"\nCurrent port selected in UI: {selected_port}")
            
            if not selected_port:
                print("No port selected in UI, skipping update")
                return True
                
            # Only find entries for the selected port
            all_newest_entries = []
            
            # Check if we have data for the selected port
            if selected_port in all_new_data:
                station_name = selected_port
                data_entries = all_new_data[station_name]
                
                try:
                    base_op = getattr(op, station_name.replace(' ', '_'))
                    table_name = f"{station_name.replace(' ', '_')}_Live_Data"
                    live_table = base_op.op(table_name)

                    # Group entries by timestamp
                    by_timestamp = {}
                    for entry in data_entries:
                        timestamp = entry.get('timestamp')
                        if not timestamp:
                            continue
                            
                        if timestamp not in by_timestamp:
                            by_timestamp[timestamp] = {
                                'timestamp': timestamp,
                                'current_speed': '',
                                'current_direction': '',
                                'bin': ''
                            }
                            
                        by_timestamp[timestamp]['current_speed'] = entry.get('speed', '')
                        by_timestamp[timestamp]['current_direction'] = entry.get('direction', '')
                        by_timestamp[timestamp]['bin'] = entry.get('bin', '')

                    # Find complete entries
                    complete_entries = []
                    for timestamp, data in by_timestamp.items():
                        is_complete = True
                        required_fields = ['current_speed', 'current_direction']
                        for field in required_fields:
                            if field not in data or not data[field]:
                                is_complete = False
                                break
                                
                        if is_complete:
                            complete_entries.append(data)
                    
                    # If no complete entries, try with relaxed requirements
                    if not complete_entries and by_timestamp:
                        print(f"No completely filled entries found for {station_name}, trying with partial data...")
                        # Use newest timestamp with at least one value
                        timestamps = sorted(by_timestamp.keys(), reverse=True)
                        for timestamp in timestamps:
                            data = by_timestamp[timestamp]
                            if ('current_speed' in data and data['current_speed']) or ('current_direction' in data and data['current_direction']):
                                print(f"Using partial data for timestamp {timestamp}")
                                complete_entries.append(data)
                                break
                    
                    # Sort by timestamp (newest first)
                    complete_entries.sort(key=lambda x: x['timestamp'], reverse=True)
                    
                    # Get the newest entry with complete data
                    if not complete_entries:
                        print(f"No usable data entries found for {station_name}")
                    else:
                        newest_entry = complete_entries[0]
                        
                        # Check existing timestamps in table
                        existing_timestamps = set()
                        for row in range(1, 3):
                            ts = live_table[row, 0].val
                            if ts:
                                existing_timestamps.add(ts)
                        
                        # Skip if newest entry timestamp is already in table
                        newest_timestamp = newest_entry['timestamp']
                        if newest_timestamp in existing_timestamps:
                            print(f"Timestamp {newest_timestamp} already in table {table_name}, skipping update")
                        else:
                            # Add the newest entry to our candidate list
                            all_newest_entries.append({
                                'station_name': station_name,
                                'timestamp': newest_timestamp,
                                'entry': newest_entry
                            })
                except Exception as e:
                    print(f"Error processing port {station_name}: {str(e)}")
                    traceback.print_exc()
            else:
                print(f"No data available for selected port {selected_port}")
                return True
            
            # No updates needed if no new data found
            if not all_newest_entries:
                print("No new data found for selected port, skipping update")
                return True
            
            # We only have one entry if any - from the selected port
            newest_entry_info = all_newest_entries[0]
            newest_station = newest_entry_info['station_name']
            newest_timestamp = newest_entry_info['timestamp']
            newest_entry = newest_entry_info['entry']
            
            print(f"\nSelected newest data from station: {newest_station}, timestamp: {newest_timestamp}")
            
            # Now find the oldest row in the selected port's table
            oldest_row = None
            oldest_timestamp = None
            oldest_table = None
            
            # We only have one table to check - the selected port
            try:
                base_op = getattr(op, selected_port.replace(' ', '_'))
                table_name = f"{selected_port.replace(' ', '_')}_Live_Data"
                live_table = base_op.op(table_name)
                oldest_table = live_table
                
                # Get timestamps from both rows
                for row in range(1, 3):
                    try:
                        ts = live_table[row, 0].val
                        if ts and ts.strip():
                            # Check if this timestamp is older than our current oldest
                            if oldest_timestamp is None or ts < oldest_timestamp:
                                oldest_timestamp = ts
                                oldest_row = row
                                print(f"Found older timestamp: {ts} in {selected_port} row {row}")
                    except Exception as e:
                        print(f"Error reading timestamp from {selected_port} row {row}: {str(e)}")
            except Exception as e:
                print(f"Error checking timestamps for {selected_port}: {str(e)}")
            
            # Double check we found a valid row to update
            print(f"Selected row for update: port={selected_port}, row={oldest_row}, timestamp={oldest_timestamp}")
                    
            # If we found a row with an older timestamp, update it
            if oldest_row and oldest_table:
                print(f"Updating row {oldest_row} in {selected_port} table with data from {newest_timestamp} (replacing {oldest_timestamp})")
                
                # Store original values for verification
                original_values = []
                for c in range(4):  # 4 columns: timestamp, speed, direction, bin
                    original_values.append(oldest_table[oldest_row, c].val)
                
                # Force update with new values - use direct cell assignment
                oldest_table[oldest_row, 0] = newest_entry.get('timestamp', '')
                oldest_table[oldest_row, 1] = newest_entry.get('current_speed', '')
                oldest_table[oldest_row, 2] = newest_entry.get('current_direction', '')
                oldest_table[oldest_row, 3] = newest_entry.get('bin', '')
                
                # Verify values were actually changed
                print(f"PORTS UPDATE VERIFICATION:")
                print(f"  Column 0: {original_values[0]} -> {oldest_table[oldest_row, 0].val}")
                print(f"  Column 1: {original_values[1]} -> {oldest_table[oldest_row, 1].val}")
                print(f"  Column 2: {original_values[2]} -> {oldest_table[oldest_row, 2].val}")
                print(f"  Column 3: {original_values[3]} -> {oldest_table[oldest_row, 3].val}")
                
                # Force a cook on the table to ensure updates are processed
                oldest_table.cook(force=True)
                
                # Set AB_State based on which row was updated - CRITICAL FOR DISPLAY UPDATE
                if oldest_row == 1:
                    parent.noah.op('AB_State').par.value1 = 1
                    print(f"Set AB_State.value1 to 1")
                elif oldest_row == 2:
                    parent.noah.op('AB_State').par.value1 = 0
                    print(f"Set AB_State.value1 to 0")

                # Start port timer - CRITICAL LINE THAT MUST BE KEPT
                parent.noah.par.Startporttimer.pulse()
                print(f"Pulsed Startporttimer")
                    
                print(f"Updated row {oldest_row} in {selected_port} table, set AB_State to {parent.noah.op('AB_State').par.value1}")
                
                # Trigger interpolation after updating the table
                #base_op.op('interpolate').par.Launchlivedatatimer.pulse()
                #print(f"Pulsed {selected_port} interpolate.Launchlivedatatimer")
                
                # Only one update performed successfully
                print("PORTS station update complete - only one row updated")
            else:
                print("No suitable row found to update")
                
            return True

        except Exception as e:
            print(f"Error in update_ports_stations: {str(e)}")
            traceback.print_exc()
            parent.noah.op('Failover_Mode_Active').par.value0 = 1
            return False

        finally:
            self._ports_update_running = False
            if 'all_new_data' in locals():
                all_new_data.clear()
                all_new_data = None

    async def initialize_regular_tables(self):
        """
        Initialize all regular station tables with data in both rows.
        """
        print("Initializing Regular Live Data tables with data in both rows...")
        
        try:
            # Regular stations
            for station in self.stations:
                await self.initialize_table(station, 'regular')
                
            # Reset the regular AB_State to start fresh
            if hasattr(parent, 'noah') and hasattr(parent.noah.op('AB_State'), 'par'):
                parent.noah.op('AB_State').par.value0 = 0

            # start timer for regular stations
            parent.noah.par.Startstationtimer.pulse()
                
            print("All Regular Live Data tables initialized successfully")
            return True
            
        except Exception as e:
            print(f"Critical error in regular table initialization: {str(e)}")
            return False

    async def initialize_ports_tables(self):
        """
        Initialize all PORTS station tables with data in both rows.
        """
        print("Initializing PORTS Live Data tables with data in both rows...")
        
        try:
            # PORTS stations
            for station in self.ports_stations:
                await self.initialize_table(station, 'ports')
                
            # Reset the PORTS AB_State to start fresh
            if hasattr(parent, 'noah') and hasattr(parent.noah.op('AB_State'), 'par'):
                parent.noah.op('AB_State').par.value1 = 0

            # start timer for PORTS stations
            parent.noah.par.Startporttimer.pulse()
                
            print("All PORTS Live Data tables initialized successfully")
            return True
            
        except Exception as e:
            print(f"Critical error in PORTS table initialization: {str(e)}")
            return False

    def update_live_data(self):
        """
        Coordinating function to update live data for both regular and PORTS stations.
        Delegates to separate async functions and manages the overall failover state.
        """
        if (hasattr(self, '_regular_update_running') and self._regular_update_running) or \
           (hasattr(self, '_ports_update_running') and self._ports_update_running):
            print("Update already in progress, skipping...")
            current_time = time.strftime("%Y-%m-%d %H:%M:%S")
            parent.noah.op('fifo1').appendRow(f"{current_time} Live Data Update already in progress, skipping...")
            return "Update already in progress"

        try:
            print("Starting Live Data Update".center(70))

            async def do_update():
                try:
                    # First verify internet connection
                    connection_ok = await self.verify_connection()
                    if not connection_ok:
                        print("Internet connectivity check failed")
                        current_time = time.strftime("%Y-%m-%d %H:%M:%S")
                        parent.noah.op('fifo1').appendRow(f"{current_time} Internet connectivity check failed")
                        parent.noah.op('Failover_Mode_Active').par.value0 = 1
                        op('Internet_Status').par.value0 = 0
                        return False

                    # Launch both updates
                    regular_result = await self.update_regular_stations()
                    ports_result = await self.update_ports_stations()
                    
                    # Determine overall success/failure based on both operations
                    if regular_result and ports_result:
                        # Both succeeded
                        parent.noah.op('Failover_Mode_Active').par.value0 = 0
                        op('Internet_Status').par.value0 = 1
                        print("\nData Update Complete - Exiting failover mode")
                        current_time = time.strftime("%Y-%m-%d %H:%M:%S")
                        parent.noah.op('fifo1').appendRow(f"{current_time} Live Update Successful - Maintaining/Entering Live Data mode")
                        return True
                    else:
                        # At least one failed - maintain failover mode
                        parent.noah.op('Failover_Mode_Active').par.value0 = 1
                        op('Internet_Status').par.value0 = 0
                        print("\nData Update Incomplete - Maintaining failover mode")
                        current_time = time.strftime("%Y-%m-%d %H:%M:%S")
                        parent.noah.op('fifo1').appendRow(f"{current_time} Live Update Failed - Maintaining failover mode")
                        return False

                except Exception as e:
                    print(f"Error in do_update: {str(e)}")
                    traceback.print_exc()
                    parent.noah.op('Failover_Mode_Active').par.value0 = 1
                    op('Internet_Status').par.value0 = 0
                    return False

            try:
                result = op.TDAsyncIO.Run([do_update()])
                return result
            except AttributeError:
                result = op.TDAsyncIO.Run([do_update()])
                return result
                
        except Exception as e:
            print(f"Critical error in live data update: {str(e)}")
            op('Internet_Status').par.value0 = 0
            parent.noah.op('Failover_Mode_Active').par.value0 = 1
            return f"Update failed: {str(e)}"

    async def initialize_all_tables(self):
        """
        Initialize all tables with data in both rows, handling regular and PORTS tables separately.
        """
        print("Initializing all Live Data tables with data in both rows...")
        
        try:
            # First verify internet connection
            connection_ok = await self.verify_connection()
            if not connection_ok:
                print("Internet connectivity check failed during initialization")
                current_time = time.strftime("%Y-%m-%d %H:%M:%S")
                parent.noah.op('fifo1').appendRow(f"{current_time} Internet connectivity check failed during initialization")
                parent.noah.op('Failover_Mode_Active').par.value0 = 1
                op('Internet_Status').par.value0 = 0
                return False
                
            # Initialize tables separately
            regular_success = await self.initialize_regular_tables()
            ports_success = await self.initialize_ports_tables()
            
            if regular_success and ports_success:
                print("All Live Data tables initialized successfully")
                parent.noah.op('Failover_Mode_Active').par.value0 = 0
                op('Internet_Status').par.value0 = 1
                return True
            else:
                print("Failed to initialize some tables")
                parent.noah.op('Failover_Mode_Active').par.value0 = 1
                op('Internet_Status').par.value0 = 0
                return False
            
        except Exception as e:
            print(f"Critical error in table initialization: {str(e)}")
            parent.noah.op('Failover_Mode_Active').par.value0 = 1
            op('Internet_Status').par.value0 = 0
            return False

    def clean_table_data(self, table_dat):
        """
        Enhanced data cleaning with aggressive spike removal and robust interpolation.
        """
        try:
            if not table_dat or table_dat.numRows <= 1:
                return False
                
            headers = [cell.val for cell in table_dat.row(0)]
            timestamps = []
            data = {header: [] for header in headers}
            
            # Extract data and parse timestamps
            from datetime import datetime
            parsed_times = []
            
            for r in range(1, table_dat.numRows):
                row = [table_dat[r, c].val for c in range(len(headers))]
                timestamps.append(row[0])
                try:
                    parsed_times.append(datetime.strptime(row[0], '%Y-%m-%d %H:%M'))
                except (ValueError, TypeError):
                    parsed_times.append(None)
                for c, header in enumerate(headers):
                    data[header].append(row[c])

            # Define sensor-specific parameters
            sensor_params = {
                'water_level': {
                    'valid_range': (-2, 8),        # Tighter range based on observed data
                    'max_rate': 0.5,               # Maximum change per hour
                    'window_size': 24,             # Hours for moving window
                    'spike_threshold': 3.0,        # Standard deviations for spike detection
                    'min_valid_window': 0.6        # Minimum fraction of valid points in window
                },
                'air_temperature': {
                    'valid_range': (30, 95),
                    'max_rate': 3.0,
                    'window_size': 12,
                    'spike_threshold': 2.5,
                    'min_valid_window': 0.7
                },
                'water_temperature': {
                    'valid_range': (40, 90),
                    'max_rate': 1.0,
                    'window_size': 24,
                    'spike_threshold': 2.0,
                    'min_valid_window': 0.7
                },
                'wind_speed': {
                    'valid_range': (0, 80),
                    'max_rate': 15.0,
                    'window_size': 6,
                    'spike_threshold': 3.5,
                    'min_valid_window': 0.5
                },
                'wind_direction': {
                    'valid_range': (0, 360),
                    'max_rate': 90.0,
                    'window_size': 6,
                    'spike_threshold': 4.0,
                    'min_valid_window': 0.5
                },
                'wind_gust': {
                    'valid_range': (0, 100),
                    'max_rate': 25.0,
                    'window_size': 6,
                    'spike_threshold': 4.0,
                    'min_valid_window': 0.5
                }
            }

            def robust_interpolate(values, times, params, max_gap=24):
                """
                Interpolate missing or invalid values using multiple techniques
                """
                result = list(values)
                window_size = params['window_size']
                
                # First pass: Mark invalid values
                for i in range(len(result)):
                    try:
                        val = float(result[i])
                        if (val < params['valid_range'][0] or 
                            val > params['valid_range'][1]):
                            result[i] = None
                    except (ValueError, TypeError):
                        result[i] = None
                
                # Second pass: Rate of change check
                for i in range(1, len(result)):
                    if result[i] is not None and result[i-1] is not None:
                        try:
                            change = abs(float(result[i]) - float(result[i-1]))
                            if change > params['max_rate']:
                                result[i] = None
                        except (ValueError, TypeError):
                            continue
                
                # Third pass: Moving window outlier detection
                for i in range(len(result)):
                    if result[i] is not None:
                        # Get window of valid values
                        start_idx = max(0, i - window_size//2)
                        end_idx = min(len(result), i + window_size//2)
                        window = [float(x) for x in result[start_idx:end_idx] 
                                 if x is not None]
                        
                        if len(window) >= window_size * params['min_valid_window']:
                            mean = sum(window) / len(window)
                            std = (sum((x - mean) ** 2 for x in window) / len(window)) ** 0.5
                            try:
                                if abs(float(result[i]) - mean) > params['spike_threshold'] * std:
                                    result[i] = None
                            except (ValueError, TypeError):
                                continue
                
                # Final pass: Interpolation
                for i in range(len(result)):
                    if result[i] is None:
                        # Find nearest valid values
                        left_idx = i - 1
                        while left_idx >= 0 and result[left_idx] is None:
                            left_idx -= 1
                            
                        right_idx = i + 1
                        while right_idx < len(result) and result[right_idx] is None:
                            right_idx += 1
                        
                        gap_size = right_idx - left_idx if (left_idx >= 0 and right_idx < len(result)) else float('inf')
                        
                        if gap_size <= max_gap:
                            # Linear interpolation for small gaps
                            if left_idx >= 0 and right_idx < len(result):
                                try:
                                    left_val = float(result[left_idx])
                                    right_val = float(result[right_idx])
                                    weight = (i - left_idx) / gap_size
                                    result[i] = str(left_val + (right_val - left_val) * weight)
                                except (ValueError, TypeError):
                                    continue
                        else:
                            # Use moving average for larger gaps
                            window_vals = []
                            for j in range(max(0, i - window_size), min(len(result), i + window_size + 1)):
                                if result[j] is not None:
                                    try:
                                        window_vals.append(float(result[j]))
                                    except (ValueError, TypeError):
                                        continue
                            if window_vals:
                                result[i] = str(sum(window_vals) / len(window_vals))
                
                return result

            # Process each column
            for header in headers[1:]:  # Skip timestamp
                sensor_type = header.lower()
                if sensor_type in sensor_params:
                    # Clean and interpolate the column
                    cleaned_values = robust_interpolate(
                        data[header],
                        parsed_times,
                        sensor_params[sensor_type]
                    )
                    data[header] = [str(round(float(v), 3)) if v is not None else ''
                                   for v in cleaned_values]
            
            # Update table
            table_dat.clear()
            table_dat.appendRow(headers)
            for i in range(len(timestamps)):
                row = [timestamps[i]] + [data[h][i] for h in headers[1:]]
                table_dat.appendRow(row)
                
            return True
            
        except Exception as e:
            print(f"Error in clean_table_data: {str(e)}")
            return False
            
        finally:
            if 'data' in locals():
                data.clear()
            gc.collect()


    def update_historic_data(self, station_info, product_type, start_date, end_date):
        """Update historic data for stations based on date range"""
        if hasattr(self, '_historic_update_running') and self._historic_update_running:
            return "Update already in progress"

        try:
            print(f"\nUpdating historic data for {station_info['name']}")
            print(f"Date range: {start_date} to {end_date}")
            
            async def do_historic_update():
                try:
                    self._historic_update_running = True
                    
                    chunk_size = 30
                    all_data = []
                    current_start = start_date
                    
                    delta = end_date - start_date
                    interval = 'h' if delta.days > 1 else '6'
                    
                    async def process_ports_chunk(current_start, chunk_end):
                        processed_records = []
                        for bin_num in [1, 0]:  # Try primary bin 1 first, then fallback to 0
                            params = {
                                'begin_date': current_start.strftime('%Y%m%d'),
                                'end_date': chunk_end.strftime('%Y%m%d'),
                                'station': station_info['id'],
                                'product': 'currents',
                                'units': self.units,
                                'time_zone': self.time_zone,
                                'format': self.format,
                                'interval': '6',
                                'bin': str(bin_num)
                            }
                            
                            url = f"{self.base_url}?{urllib.parse.urlencode(params)}"
                            success, data = await self.make_api_request(url)
                            
                            if success and data and 'data' in data:
                                for entry in data['data']:
                                    if all(k in entry for k in ['s', 'd']):
                                        processed_records.append({
                                            "timestamp": entry.get('t', 'N/A'),
                                            "speed": entry.get('s', 'N/A'),
                                            "direction": entry.get('d', 'N/A'),
                                            "bin": str(bin_num),
                                            "flags": entry.get('f', 'N/A'),
                                            "station": station_info['id'],
                                            "station_name": station_info['name'],
                                            "product": "currents"
                                        })
                                
                                if processed_records:
                                    print(f"Found {len(processed_records)} records for bin {bin_num}")
                                    return processed_records
                        
                        return processed_records

                    async def process_regular_chunk(current_start, chunk_end):
                        processed_records = []
                        products = ['water_temperature', 'water_level', 'wind', 'air_temperature']
                        
                        for product in products:
                            params = {
                                'begin_date': current_start.strftime('%Y%m%d'),
                                'end_date': chunk_end.strftime('%Y%m%d'),
                                'station': station_info['id'],
                                'product': product,
                                'units': self.units,
                                'time_zone': self.time_zone,
                                'format': self.format,
                                'interval': interval
                            }
                            
                            if product == 'water_level':
                                params['datum'] = self.datum
                            
                            url = f"{self.base_url}?{urllib.parse.urlencode(params)}"
                            success, data = await self.make_api_request(url)
                            
                            if success and data and 'data' in data:
                                for record in data['data']:
                                    if product == 'wind':
                                        if all(k in record for k in ['s', 'd', 'g']):
                                            processed_records.append({
                                                "timestamp": record.get('t', 'N/A'),
                                                "speed": record.get('s', 'N/A'),
                                                "direction": record.get('d', 'N/A'),
                                                "gust": record.get('g', 'N/A'),
                                                "flags": record.get('f', 'N/A'),
                                                "station": station_info['id'],
                                                "station_name": station_info['name'],
                                                "product": product
                                            })
                                    else:
                                        value = record.get('v')
                                        if value and value != "":
                                            processed_records.append({
                                                "timestamp": record.get('t', 'N/A'),
                                                "value": value,
                                                "flags": record.get('f', 'N/A'),
                                                "station": station_info['id'],
                                                "station_name": station_info['name'],
                                                "product": product
                                            })
                                
                                print(f"Found {len(processed_records)} records for {product}")
                        
                        return processed_records

                    total_chunks = (end_date - start_date).days // chunk_size + 1
                    processed_chunks = 0

                    while current_start < end_date:
                        chunk_end = min(current_start + datetime.timedelta(days=chunk_size), end_date)
                        
                        try:
                            async with asyncio.timeout(30):  # 30 second timeout per chunk
                                if product_type == 'ports':
                                    chunk_data = await process_ports_chunk(current_start, chunk_end)
                                else:
                                    chunk_data = await process_regular_chunk(current_start, chunk_end)
                                
                                if chunk_data:
                                    all_data.extend(chunk_data)
                        except asyncio.TimeoutError:
                            print(f"Timeout processing chunk from {current_start} to {chunk_end}")
                            #parent.noah.op('fifo1').appendRow(f"Timeout processing chunk from {current_start} to {chunk_end}")
                        except Exception as e:
                            print(f"Error processing chunk: {str(e)}")
                            #parent.noah.op('fifo1').appendRow(f"Error processing chunk: {str(e)}")
                        
                        processed_chunks += 1
                        print(f"Processed chunk {processed_chunks}/{total_chunks} ({(processed_chunks/total_chunks)*100:.1f}%)")
                        
                        current_start = chunk_end + datetime.timedelta(days=1)
                        await asyncio.sleep(1)

                    if all_data:
                        print(f"Processing {len(all_data)} total records")
                        base_op_name = station_info['name'].replace(' ', '_')
                        base_op = getattr(op, base_op_name)
                        
                        if delta.days <= 1:
                            table_name = f"{base_op_name}_Data_last_day"
                        elif delta.days <= 7:
                            table_name = f"{base_op_name}_Data_last_week"
                        elif delta.days <= 31:
                            table_name = f"{base_op_name}_Data_last_month"
                        else:
                            table_name = f"{base_op_name}_Data_last_year"

                        historic_table = base_op.op(table_name)
                        if not historic_table:
                            historic_table = base_op.create(tableDAT, table_name)
                        
                        if product_type == 'ports':
                            headers = ['timestamp', 'speed', 'direction', 'bin']
                        else:
                            headers = ['timestamp', 'air_temperature', 'water_level', 'water_temperature', 
                                     'wind_speed', 'wind_direction', 'wind_gust']
                        
                        historic_table.clear()
                        historic_table.appendRow(headers)
                        
                        # Create dictionary to store data by timestamp
                        timestamp_data = {}
                        for entry in all_data:
                            timestamp = entry['timestamp']
                            if timestamp not in timestamp_data:
                                timestamp_data[timestamp] = {
                                    'timestamp': timestamp,
                                    **{col: '-1000' for col in headers if col != 'timestamp' and col != 'bin'}
                                }
                            
                            if product_type == 'ports':
                                timestamp_data[timestamp].update({
                                    'speed': entry.get('speed', '-1000'),
                                    'direction': entry.get('direction', '-1000'),
                                    'bin': entry.get('bin', '')
                                })
                            else:
                                product = entry.get('product')
                                if product == 'water_temperature':
                                    timestamp_data[timestamp]['water_temperature'] = entry.get('value', '-1000')
                                elif product == 'water_level':
                                    timestamp_data[timestamp]['water_level'] = entry.get('value', '-1000')
                                elif product == 'air_temperature':
                                    timestamp_data[timestamp]['air_temperature'] = entry.get('value', '-1000')
                                elif product == 'wind':
                                    timestamp_data[timestamp].update({
                                        'wind_speed': entry.get('speed', '-1000'),
                                        'wind_direction': entry.get('direction', '-1000'),
                                        'wind_gust': entry.get('gust', '-1000')
                                    })
                        
                        print(f"Writing {len(timestamp_data)} records to table")
                        for timestamp in sorted(timestamp_data.keys()):
                            row_data = timestamp_data[timestamp]
                            row = [row_data.get(col, '-1000' if col != 'timestamp' and col != 'bin' else '') 
                                  for col in headers]
                            historic_table.appendRow(row)
                        
                        print(f"Successfully populated table {table_name} with {len(timestamp_data)} records")
                        base_op.op('folder_setup').module.setup_and_cache()
                        return True
                            
                    else:
                        print("No data collected for the specified period")
                        return False
                        
                except Exception as e:
                    print(f"Error updating historic data: {str(e)}")
                    traceback.print_exc()
                    return False
                    
                finally:
                    current_time = time.strftime("%Y-%m-%d %H:%M:%S")
                    parent.noah.op('fifo1').appendRow(current_time + "Historic Update Complete")
                    self._historic_update_running = False

            try:
                result = op.TDAsyncIO.Run([do_historic_update()])
                return result
            except AttributeError:
                result = op.TDAsyncIO.Run([do_historic_update()])
                return result

        except Exception as e:
            print(f"Critical error in historic data update: {str(e)}")
            self._historic_update_running = False
            return f"Update failed: {str(e)}"




