from src.utils.logger import LoggerService

logger = LoggerService().get_logger(__name__, '/state/stateModule')

class LookupMAC():
    def __init__(
        self
    ) -> None:
        self.vendors_mapping = {}
        self.oui_filepath = "src/data/oui.txt"

    def update_vendor_list(
        self
    ) -> None:
        pass

    def sanitise_mac(
        self, 
        _mac: str
    ) -> str:
        mac = _mac.replace(":", "").replace("-", "").replace(".", "").upper()
        try:
            int(mac, 16)
        except ValueError:
            logger.error(f"MAC address {_mac} contains invalid characters. Please ensure it is in the correct format")
            return None
        except Exception as Err:
            logger.error(f"An error occurred while fetching vendor information for MAC address {mac}")
            return None
        return mac

    def load_vendor_list(
        self
    ) -> None:
        with open(self.oui_filepath, mode = 'r') as oui_file:
            for line in oui_file:
                if "(base 16)" in line:
                    prefix, vendor = (i.strip() for i in line.split("(base 16)", 1))
                    self.vendors_mapping[prefix] = vendor

    def mac_lookup(
        self, 
        mac: str
    ) -> str:
        sanintised_mac = self.sanitise_mac(mac)
        if sanintised_mac is None:
            return None
        if len(self.vendors_mapping) == 0:
            self.load_vendor_list()
        try:
            return self.vendors_mapping[sanintised_mac[:6]]
        except KeyError:
            logger.warning("Vendor lookup failed. No matching vendor found for MAC address")
            return None
