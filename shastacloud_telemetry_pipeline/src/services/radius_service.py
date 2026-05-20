import os
import re
import binascii
import ipaddress
import datetime

from src.utils import datetime_utils
from src.utils.logger import LoggerService

logger = LoggerService().get_logger(__name__, '/main/mainModule')
radius_dict_path = "src/data/radius_dict/dictionary"

def is_printable_ascii(s):
    """Return True if string contains only printable ASCII characters."""
    return all(32 <= ord(c) <= 126 for c in s)

class RadiusService:
    def __init__(
        self
    ) -> None:
        """Loads RADIUS dictionary including vendor-specific attributes."""
        self.attributes = {}
        self.value_mappings = {}
        self.vendors = {}
        self.vendor_ids = {}
        self.loaded_files = set()
        logger.debug("Loading AAA RADIUS dictionary in memory")
        self._load_dictionary(radius_dict_path)
        logger.debug("Successfully loaded AAA RADIUS dictionary")

    def _load_dictionary(
        self, 
        dictionary_file: str
    ) -> None:
        """Parses FreeRADIUS dictionary and included files."""
        dictionary_file = os.path.abspath(dictionary_file)
        if dictionary_file in self.loaded_files:
            return
        self.loaded_files.add(dictionary_file)

        current_vendor = None

        with open(dictionary_file, 'r') as file:
            for line in file:
                line = line.strip()
                if not line or line.startswith('#'):
                    continue

                parts = re.split(r'\s+', line)

                if parts[0] == "$INCLUDE" and len(parts) > 1:
                    included_file = os.path.join(os.path.dirname(dictionary_file), parts[1])
                    if os.path.exists(included_file):
                        self._load_dictionary(included_file)
                    else:
                        logger.warning(f"Included dictionary file '{included_file}' not found.")
                    continue

                if parts[0] == "BEGIN-VENDOR" and len(parts) > 1:
                    current_vendor = parts[1]
                    self.vendors[current_vendor] = {}
                    continue

                if parts[0] == "END-VENDOR" and len(parts) > 1:
                    if current_vendor == parts[1]:
                        current_vendor = None
                    else:
                        logger.warning(f"Mismatched END-VENDOR for {parts[1]}")
                    continue

                if parts[0] == "VENDOR" and len(parts) >= 3:
                    _, vendor_name, vendor_id = parts[:3]
                    self.vendor_ids[int(vendor_id)] = vendor_name
                    continue

                if parts[0] == "ATTRIBUTE" and len(parts) >= 4:
                    _, name, attr_id, data_type = parts[:4]
                    if current_vendor:
                        self.vendors.setdefault(current_vendor, {})[attr_id] = (name, data_type)
                    else:
                        self.attributes[attr_id] = (name, data_type)
                    continue

                if parts[0] == "VALUE" and len(parts) >= 4:
                    _, attr_name, human_readable, value = parts[:4]
                    try:
                        # Support both integer and hex formats (0x-prefixed values)
                        value = int(value, 16) if value.lower().startswith("0x") else int(value)
                        if attr_name not in self.value_mappings:
                            self.value_mappings[attr_name] = {}
                        self.value_mappings[attr_name][value] = human_readable
                    except ValueError:
                        logger.warning(f"Skipping invalid VALUE line - {line}")
                    continue
    
    def get_attribute_length(
        self, 
        hex_value: str
    ) -> int:
        """Calculate aaa attribute lenght"""
        try:
            if hex_value is None:
                return 0
            byte_value = binascii.unhexlify(hex_value)
            return len(byte_value) + 2
        except binascii.Error:
            byte_value = hex_value.encode('utf-8')
            return len(byte_value)
    
    def parse_attribute(
        self, 
        attr_id: int, 
        attr_len: int, 
        hex_value: str
    ) -> tuple:
        """Converts raw attribute ID, length, and hex value into human-readable format."""
        vendor_name = None
        attr_name = None
        attr_data_type = None
        try:
            raw_value = binascii.unhexlify(hex_value)
        except binascii.Error as e:
            raw_value = binascii.hexlify(hex_value.encode('utf-8'))
            raw_value = binascii.unhexlify(raw_value)

        # Check if this is a vendor-specific attribute
        if attr_id == 26 and len(raw_value) >= 6:
            vendor_id = int.from_bytes(raw_value[:4], byteorder="big")
            vendor_name = self.vendor_ids.get(vendor_id, f"Vendor-{vendor_id}")
            sub_attr_id = raw_value[4]  # Extract sub-attribute ID
            raw_value = raw_value[6:]  # Extract the sub-attribute value

            # Lookup the vendor-specific sub-attribute
            if vendor_name in self.vendors and str(sub_attr_id) in self.vendors[vendor_name]:
                attr_name, attr_data_type = self.vendors[vendor_name][str(sub_attr_id)]
            else:
                attr_name = f"Unknown-Vendor-Attr-{sub_attr_id}"

        else:
            # Lookup standard attributes
            attr_name, attr_data_type = self.attributes.get(str(attr_id), (f"Unknown ({attr_id})", None))

        if not attr_name:
            return f"Unknown ({attr_id})", raw_value.hex(), vendor_name

        try:
            if attr_data_type == "integer":
                value = int.from_bytes(raw_value, byteorder="big")
                if attr_name in self.value_mappings and value in self.value_mappings[attr_name]:
                    return attr_name, self.value_mappings[attr_name][value], vendor_name
                return attr_name, value, vendor_name

            elif attr_data_type == "ipaddr":
                if len(raw_value) == 4:
                    return attr_name, str(ipaddress.IPv4Address(raw_value)), vendor_name
                else:
                    return attr_name, raw_value.hex(), vendor_name  # Invalid length fallback

            elif attr_data_type == "date":
                if len(raw_value) == 4:
                    timestamp = int.from_bytes(raw_value, byteorder="big")
                    return attr_name, datetime_utils.epoch_to_utc(timestamp).strftime('%Y-%m-%d %H:%M:%S UTC'), vendor_name
                else:
                    return attr_name, raw_value.hex(), vendor_name  # Invalid length fallback

            elif attr_data_type == "string":
                decoded_value = raw_value.decode('utf-8', errors='ignore')
                return attr_name, decoded_value if is_printable_ascii(decoded_value) else raw_value.hex(), vendor_name

            elif attr_data_type == "octets":
                return attr_name, raw_value.hex(), vendor_name

        except Exception as e:
            logger.error(f"Error parsing value: {e}")
            return attr_name, raw_value.hex(), vendor_name

        return attr_name, raw_value.hex(), vendor_name
