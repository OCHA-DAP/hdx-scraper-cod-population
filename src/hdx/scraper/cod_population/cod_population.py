#!/usr/bin/python
"""cod population scraper"""

import csv
import logging
import re
from unicodedata import normalize

import numpy as np
from hdx.api.configuration import Configuration
from hdx.api.utilities.hdx_error_handler import HDXErrorHandler
from hdx.data.dataset import Dataset
from hdx.data.resource import Resource
from hdx.location.adminlevel import AdminLevel
from hdx.location.country import Country
from hdx.pipelineutils.hapi_admins import complete_admins
from hdx.utilities.dateparse import iso_string_from_datetime, parse_date_range
from hdx.utilities.dictandlist import (
    dict_of_dicts_add,
    dict_of_lists_add,
    dict_of_sets_add,
)
from hdx.utilities.retriever import Retrieve
from pandas import DataFrame, isna, read_csv, read_excel

from hdx.scraper.cod_population.changed_pcodes import blank_changed_pcodes

logger = logging.getLogger(__name__)


class CODPopulation:
    def __init__(
        self,
        configuration: Configuration,
        retriever: Retrieve,
        temp_dir: str,
        error_handler: HDXErrorHandler,
    ):
        self._configuration = configuration
        self._retriever = retriever
        self._temp_dir = temp_dir
        self._error_handler = error_handler
        self._admins = []
        self.data = {}
        self.metadata = {}
        self.nonmatching_headers = {}
        self.year_sources = {}

    def download_excel_data(self, iso3: str, dataset: Dataset) -> tuple[list, dict]:
        dataset_name = dataset["name"]
        missing_levels = []
        data = {}
        excel_resources = [
            r
            for r in dataset.get_resources()
            if r.get_format() in ["xlsx", "xls"]
            and "gazetteer" not in r["description"].lower()
            and "taxonomy" not in r["description"].lower()
        ]
        if len(excel_resources) == 0:
            self._error_handler.add_message(
                "Population",
                dataset_name,
                "No excel resource found",
            )
            return missing_levels, data
        if len(excel_resources) > 1:
            excel_resources = _select_latest_resource(excel_resources)
        if len(excel_resources) > 1:
            self._error_handler.add_message(
                "Population",
                dataset_name,
                "more than one excel resource found",
            )
            return missing_levels, data
        resource = excel_resources[0]
        resource_id = resource["id"]
        dict_of_dicts_add(self.metadata, "resource_ids", iso3, resource_id)
        resource_name = resource["name"]
        dict_of_dicts_add(self.metadata, "resource_names", iso3, resource_name)
        filepath = self._retriever.download_file(resource["url"])
        excel_data = read_excel(filepath, sheet_name=None)
        for admin_level in range(5):
            sheetnames = [
                s
                for s in excel_data
                if bool(re.match(f".*adm(in)?.?{admin_level}.*", s, re.IGNORECASE))
            ]
            if len(sheetnames) == 0:
                missing_levels.append(admin_level)
                continue
            if len(sheetnames) > 1:
                self._error_handler.add_message(
                    "Population",
                    dataset_name,
                    f"more than one adm{admin_level} tab found",
                )
                continue
            data[admin_level] = excel_data[sheetnames[0]]
        return missing_levels, data

    def download_csv_data(self, iso3: str, dataset: Dataset) -> tuple[list, dict]:
        dataset_name = dataset["name"]
        missing_levels = []
        data = {}
        for admin_level in range(5):
            # Find a csv resource for each admin level
            adm_resources = [
                r
                for r in dataset.get_resources()
                if r.get_format() == "csv"
                and re.match(f".*adm(in)?{admin_level}.*", r["name"], re.IGNORECASE)
            ]
            if len(adm_resources) == 0:
                missing_levels.append(admin_level)
                continue
            if len(adm_resources) > 1:
                adm_resources = _select_latest_resource(adm_resources)
            if len(adm_resources) > 1:
                self._error_handler.add_message(
                    "Population",
                    dataset_name,
                    f"more than one adm{admin_level} resource found",
                )
                continue
            resource = adm_resources[0]
            resource_id = resource["id"]
            dict_of_dicts_add(
                self.metadata, "resource_ids", f"{iso3}_{admin_level}", resource_id
            )
            resource_name = resource["name"]
            dict_of_dicts_add(
                self.metadata, "resource_names", f"{iso3}_{admin_level}", resource_name
            )
            filepath = self._retriever.download_file(resource["url"])
            encoding = self._configuration["encoding_exceptions"].get(
                resource["name"], "utf-8"
            )
            csv_data = read_csv(filepath, encoding=encoding)
            adm_cols = [col for col in csv_data.columns if col.startswith("ADM")]
            csv_data[adm_cols] = csv_data[adm_cols].fillna("")
            data[admin_level] = csv_data

        return missing_levels, data

    def download_country_data(self, iso3: str) -> None:
        dataset_name = f"cod-ps-{iso3.lower()}"
        dataset = Dataset.read_from_hdx(dataset_name)
        if not dataset:
            return
        if dataset["archived"] or dataset.get("cod_level") is None:
            return

        logger.info(f"Downloading population data for {iso3}")
        year_end = int(dataset.get_time_period(date_format="%Y")["enddate_str"])
        source = dataset["dataset_source"]
        organization = dataset.get_organization()["display_name"]
        dataset_id = dataset["id"]

        hrp = "Y" if Country.get_hrp_status_from_iso3(iso3) else "N"
        gho = "Y" if Country.get_gho_status_from_iso3(iso3) else "N"

        csv_resources = [
            r
            for r in dataset.get_resources()
            if r.get_format() == "csv"
            and re.match(".*adm(in)?[0-5].*", r["name"], re.IGNORECASE)
        ]
        if len(csv_resources) == 0:
            missing_levels, data = self.download_excel_data(iso3, dataset)
        else:
            missing_levels, data = self.download_csv_data(iso3, dataset)

        for admin_level, rows in data.items():
            resource_id = self.metadata["resource_ids"].get(
                iso3, self.metadata["resource_ids"].get(f"{iso3}_{admin_level}")
            )
            resource_name = self.metadata["resource_names"].get(
                iso3, self.metadata["resource_names"].get(f"{iso3}_{admin_level}")
            )
            encoding = self._configuration["encoding_exceptions"].get(
                resource_name, "utf-8"
            )
            rows.columns = (x.lower().replace(" ", "") for x in rows.columns)
            headers = list(rows.columns)
            # Find the correct p-code header and admin name headers
            adm_code_headers = {}
            adm_name_headers = {}
            for adm_level in range(1, admin_level + 1):
                code_headers = _get_code_headers(headers, adm_level)
                name_headers = _get_name_headers(
                    headers, adm_level, self._configuration["non_latin_alphabets"]
                )
                if len(code_headers) == 0:
                    self._error_handler.add_message(
                        "Population",
                        dataset_name,
                        f"adm{adm_level} code header not found in adm{admin_level}",
                    )
                else:
                    adm_code_headers[adm_level] = code_headers[0]
                if len(name_headers) == 0:
                    self._error_handler.add_message(
                        "Population",
                        dataset_name,
                        f"adm{adm_level} name header not found in adm{admin_level}",
                    )
                else:
                    adm_name_headers[adm_level] = name_headers[0]
            reference_year = self._configuration["reference_year_exceptions"].get(
                resource_name
            )
            resource_year = _get_resource_year(resource_name)
            if reference_year:
                dict_of_sets_add(self.year_sources, iso3, "exception")
            for _, row in rows.iterrows():
                row_non_null = [r for r in row if r]
                if "#" in str(row_non_null[0]):
                    continue
                if not reference_year:
                    if "year" in headers:
                        reference_year = int(row["year"])
                        dict_of_sets_add(self.year_sources, iso3, "date header")
                    elif resource_year != -1:
                        reference_year = resource_year
                        dict_of_sets_add(self.year_sources, iso3, "resource name")
                    else:
                        reference_year = year_end
                        dict_of_sets_add(self.year_sources, iso3, "dataset date")
                dict_of_sets_add(self.metadata, "reference_year", reference_year)
                adm_codes = {}
                adm_names = {}
                for adm_level in range(1, admin_level + 1):
                    adm_code_header = adm_code_headers.get(adm_level)
                    if adm_code_header:
                        pcode = row[adm_code_header]
                        if isinstance(pcode, str):
                            if "E+" in pcode:
                                pcode = str(int(float(pcode)))
                        else:
                            pcode = str(pcode)
                        adm_codes[adm_level] = pcode
                    adm_name_header = adm_name_headers.get(adm_level)
                    if adm_name_header:
                        adm_name = row[adm_name_header]
                        if encoding == "latin-1":
                            try:
                                adm_name = normalize(
                                    "NFKD",
                                    adm_name.encode("latin-1", "ignore").decode(
                                        "utf-8"
                                    ),
                                )
                            except UnicodeDecodeError:
                                pass
                        adm_names[adm_level] = adm_name

                for header in headers:
                    if not _match_population_header(header):
                        dict_of_sets_add(self.nonmatching_headers, iso3, header)
                        continue
                    population = row[header]
                    if population is None or isna(population):
                        continue
                    if population == "NA":
                        population = 0
                        self._error_handler.add_message(
                            "Population",
                            dataset_name,
                            f"adm{admin_level} has NA population values",
                            message_type="warning",
                        )
                    if isinstance(population, str):
                        population = population.replace(",", "")
                    population = int(float(population))
                    gender, age_range = _get_gender_and_age_range(header)
                    min_age, max_age = _get_min_and_max_age(age_range)
                    if max_age and min_age and max_age < min_age:
                        self._error_handler.add_message(
                            "Population",
                            dataset_name,
                            f"adm{admin_level} has weird header {header}",
                        )
                        continue

                    population_values = {
                        "Population_group": header.upper(),
                        "Gender": gender,
                        "Age_range": age_range,
                        "Age_min": min_age,
                        "Age_max": max_age,
                        "Population": population,
                        "Reference_year": reference_year,
                        "Source": source,
                        "Contributor": organization,
                        "dataset_hdx_id": dataset_id,
                        "resource_hdx_id": resource_id,
                    }
                    population_row = {
                        "ISO3": iso3,
                        "has_hrp": hrp,
                        "in_gho": gho,
                        "admin_level": admin_level,
                        "Country": Country.get_country_name_from_iso3(iso3),
                    }
                    for adm_level in range(1, 5):
                        population_row[f"ADM{adm_level}_PCODE"] = adm_codes.get(
                            adm_level
                        )
                        population_row[f"ADM{adm_level}_NAME"] = adm_names.get(
                            adm_level
                        )
                    population_row.update(population_values)
                    dict_of_lists_add(self.data, admin_level, population_row)

        if len(missing_levels) == 5:
            self._error_handler.add_message(
                "Population",
                dataset_name,
                "Missing all admin levels",
            )
        else:
            dict_of_lists_add(self.metadata, "countries", iso3)
        missing_levels = _check_missing_levels(missing_levels)
        if len(missing_levels) > 0:
            error_message = f"missing unexpected admin levels: {missing_levels}"
            self._error_handler.add_message(
                "Population",
                dataset_name,
                error_message,
            )

    def generate_dataset(self) -> Dataset:
        dataset_name = self._configuration["dataset_name"]
        logger.info(f"Generating {dataset_name}...")
        dataset = Dataset(
            {
                "name": dataset_name,
                "title": self._configuration["dataset_title"],
            }
        )
        dataset.add_country_locations(self.metadata["countries"])
        year_start = min(self.metadata["reference_year"])
        year_end = max(self.metadata["reference_year"])
        dataset.set_time_period_year_range(year_start, year_end)
        dataset.add_tags(self._configuration["tags"])
        dataset["cod_level"] = "cod-ps"

        for admin_level, admin_data in self.data.items():
            resourcedata = {
                "name": f"cod_population_admin{admin_level}.csv",
                "description": " ",
            }
            if admin_level > 0:
                resourcedata["p_coded"] = True
            dataset.generate_resource(
                folder=self._retriever.temp_dir,
                filename=f"cod_population_admin{admin_level}.csv",
                rows=admin_data,
                resourcedata=resourcedata,
                headers=self._configuration["headers"],
                encoding="utf-8-sig",
            )
        for level in list(self.data.keys()):
            if level > 2:
                del self.data[level]
        return dataset

    def get_pcodes(self) -> None:
        for admin_level in [1, 2]:
            admin_config = {
                "admin_name_mappings": self._configuration["admin_name_mappings"].get(
                    admin_level, {}
                )
            }
            admin = AdminLevel(
                admin_config, admin_level=admin_level, retriever=self._retriever
            )
            admin.setup_from_url()
            admin.load_legacy_pcodes()
            admin.load_legacy_pcode_formats()
            self._admins.append(admin)

    def generate_hapi_dataset(self) -> Dataset:
        dataset_name = self._configuration["hapi_dataset_name"]
        logger.info(f"Generating {dataset_name}...")
        # Set up admin levels and p-codes
        self.get_pcodes()

        dataset = Dataset(
            {
                "name": dataset_name,
                "title": self._configuration["hapi_dataset_title"],
            }
        )
        dataset.add_country_locations(self.metadata["countries"])
        year_start = min(self.metadata["reference_year"])
        year_end = max(self.metadata["reference_year"])
        dataset.set_time_period_year_range(year_start, year_end)
        dataset.add_tags(self._configuration["tags"])

        headers = self._configuration["hapi_headers"]
        hrp_filename = "hdx_hapi_population_global_hrp.csv"
        non_hrp_filename = "hdx_hapi_population_global_non_hrp.csv"
        hrp_path = self._retriever.temp_dir / hrp_filename
        non_hrp_path = self._retriever.temp_dir / non_hrp_filename

        with (
            open(hrp_path, "w", newline="", encoding="utf-8-sig") as hrp_file,
            open(non_hrp_path, "w", newline="", encoding="utf-8-sig") as non_hrp_file,
        ):
            writer_hrp = csv.DictWriter(
                hrp_file, fieldnames=headers, extrasaction="ignore"
            )
            writer_non_hrp = csv.DictWriter(
                non_hrp_file, fieldnames=headers, extrasaction="ignore"
            )

            writer_hrp.writeheader()
            writer_non_hrp.writeheader()

            for admin_level in list(self.data.keys()):
                if admin_level > 2:
                    continue
                admin_data = self.data.get(admin_level)
                if not admin_data:
                    continue
                # Free from self.data immediately to release memory
                self.data[admin_level] = None

                admin_data = DataFrame(admin_data)
                admin_data.replace(np.nan, None, inplace=True)
                admin_data.rename(
                    columns={
                        "ISO3": "location_code",
                        "ADM1_NAME": "provider_admin1_name",
                        "ADM2_NAME": "provider_admin2_name",
                        "Gender": "gender",
                        "Age_range": "age_range",
                        "Age_min": "min_age",
                        "Age_max": "max_age",
                        "Population": "population",
                    },
                    inplace=True,
                )

                # check for duplicates
                pcode_header = (
                    "location_code" if admin_level == 0 else f"ADM{admin_level}_PCODE"
                )
                subset = admin_data[
                    [
                        pcode_header,
                        "provider_admin1_name",
                        "provider_admin2_name",
                        "gender",
                        "age_range",
                    ]
                ]
                duplicates = subset.duplicated(keep=False)
                admin_data["error"] = None
                admin_data.loc[duplicates, "error"] = "Duplicate row"
                if sum(duplicates) > 0:
                    isos = admin_data.loc[duplicates, "location_code"]
                    isos = list(set(isos))
                    for iso in isos:
                        self._error_handler.add_message(
                            "Population",
                            f"cod-ps-{iso.lower()}",
                            f"Duplicates found at admin {admin_level}",
                            resource_name=self.metadata["resource_names"][
                                f"{iso}_{admin_level}"
                            ],
                            err_to_hdx=True,
                        )

                # Convert to records to write out
                records = admin_data.to_dict("records")
                # Free DataFrame and auxiliary structures immediately
                del admin_data, subset, duplicates

                # Now write the records
                for row in records:
                    country_iso = row["location_code"]
                    newrow = {
                        "location_code": country_iso,
                        "has_hrp": row["has_hrp"],
                        "in_gho": row["in_gho"],
                        "provider_admin1_name": row["provider_admin1_name"],
                        "provider_admin2_name": row["provider_admin2_name"],
                    }
                    # Check p-codes
                    if admin_level > 0:
                        provider_admin1_name = row["provider_admin1_name"]
                        provider_admin2_name = row["provider_admin2_name"]
                        provider_adm_names = [
                            provider_admin1_name,
                            provider_admin2_name,
                        ]
                        if country_iso in self._configuration["matching_exceptions"]:
                            adm_codes = ["", ""]
                        else:
                            adm_codes = [row["ADM1_PCODE"], row["ADM2_PCODE"]]
                        adm_names = ["", ""]
                        admin2_key = f"{country_iso}|{provider_admin2_name}"
                        try:
                            if (
                                country_iso in self._configuration["no_pcode_countries"]
                                or admin2_key in self._configuration["no_pcode_admin2s"]
                            ):
                                adm_codes = ["", ""]
                                warnings = []
                            else:
                                _, warnings = complete_admins(
                                    self._admins,
                                    country_iso,
                                    provider_adm_names,
                                    adm_codes,
                                    adm_names,
                                    fuzzy_match=False,
                                )
                            if (
                                admin2_key
                                in self._configuration["no_admin2_pcode_admin2s"]
                            ):
                                adm_codes[1] = ""
                                adm_names[1] = ""
                            blank_changed_pcodes(
                                self._configuration,
                                country_iso,
                                admin_level,
                                adm_codes,
                                adm_names,
                            )
                        except IndexError:
                            adm_codes = ["", ""]
                            warnings = [f"PCode unknown {adm_codes[1]}->''"]
                        except TypeError:
                            logger.error(
                                f"Invalid admin name in {country_iso}: {provider_admin1_name} {provider_admin2_name}!"
                            )
                            raise

                        for warning in warnings:
                            self._error_handler.add_message(
                                "Population",
                                f"cod-ps-{country_iso.lower()}",
                                warning,
                                message_type="warning",
                            )
                        newrow["admin1_code"] = adm_codes[0]
                        newrow["admin1_name"] = adm_names[0]
                        newrow["admin2_code"] = adm_codes[1]
                        newrow["admin2_name"] = adm_names[1]
                    else:
                        newrow["admin1_code"] = ""
                        newrow["admin1_name"] = ""
                        newrow["admin2_code"] = ""
                        newrow["admin2_name"] = ""
                        warnings = []

                    newrow["admin_level"] = admin_level
                    newrow["gender"] = row["gender"]
                    newrow["age_range"] = row["age_range"]
                    newrow["min_age"] = (
                        None if row["min_age"] is None else int(row["min_age"])
                    )
                    newrow["max_age"] = (
                        None if row["max_age"] is None else int(row["max_age"])
                    )
                    newrow["population"] = row["population"]

                    start_date, end_date = parse_date_range(str(row["Reference_year"]))
                    newrow["reference_period_start"] = iso_string_from_datetime(
                        start_date
                    )
                    newrow["reference_period_end"] = iso_string_from_datetime(end_date)

                    newrow["dataset_hdx_id"] = row["dataset_hdx_id"]
                    newrow["resource_hdx_id"] = row["resource_hdx_id"]
                    newrow["warning"] = "|".join(warnings)
                    newrow["error"] = row["error"]

                    if newrow["has_hrp"] == "Y":
                        writer_hrp.writerow(newrow)
                    else:
                        writer_non_hrp.writerow(newrow)

                # Free records for this admin level
                del records

        hapi_resource_configuration = self._configuration["hapi_resources"]
        # Create HRP Resource
        resource_hrp = Resource(
            {
                "name": hapi_resource_configuration["hrp"]["name"],
                "description": hapi_resource_configuration["hrp"]["description"],
                "p_coded": True,
            }
        )
        resource_hrp.set_format("csv")
        resource_hrp.set_file_to_upload(hrp_path)
        dataset.add_update_resource(resource_hrp)

        # Create Non-HRP Resource
        resource_non_hrp = Resource(
            {
                "name": hapi_resource_configuration["non_hrp"]["name"],
                "description": hapi_resource_configuration["non_hrp"]["description"],
                "p_coded": True,
            }
        )
        resource_non_hrp.set_format("csv")
        resource_non_hrp.set_file_to_upload(non_hrp_path)
        dataset.add_update_resource(resource_non_hrp)

        return dataset


def _get_code_headers(headers: list[str], admin_level: int) -> list[str]:
    pattern = f"adm(in)?{admin_level}_?p?code"
    code_headers = [
        header for header in headers if re.match(pattern, header, re.IGNORECASE)
    ]
    return code_headers


def _get_name_headers(
    headers: list[str], admin_level: int, non_latin_alphabets: list[str]
) -> list[str]:
    pattern = f"(adm(in)?{admin_level}(name)?_?)((name$)|[a-z][a-z]$)"
    other_pattern = f"^name_?{admin_level}$"
    name_headers = [
        header
        for header in headers
        if re.match(pattern, header, re.IGNORECASE)
        or re.match(other_pattern, header, re.IGNORECASE)
    ]
    if len(name_headers) <= 1:
        return name_headers
    en_name_headers = [n for n in name_headers if n[-3:].lower() == "_en"]
    if len(en_name_headers) == 1:
        return en_name_headers
    latin_name_headers = [
        n
        for n in name_headers
        if n[-3] == "_" and n[-2:].lower() not in non_latin_alphabets
    ]
    if len(latin_name_headers) > 0:
        return latin_name_headers
    return name_headers


def _match_population_header(header: str) -> bool:
    total_pattern = "^[FMT]_TL$"
    range_pattern = "^[FMT]_[0-9]{1,3}_?[0-9]{1,3}$"
    plus_pattern = "^[FMT]_[0-9]{2,3}_?plus$"
    match = bool(
        re.match(total_pattern, header, re.IGNORECASE)
        or re.match(range_pattern, header, re.IGNORECASE)
        or re.match(plus_pattern, header, re.IGNORECASE)
    )
    return match


def _get_gender_and_age_range(header: str) -> tuple[str, str]:
    components = header.lower().split("_")
    gender = components[0]
    if gender == "t":
        gender = "all"
    if components[1] == "tl":
        age_range = "all"
        return gender, age_range
    # header format: f_00 or m_100
    if len(components) == 2 and len(components[1]) < 4:
        components.append(components[1])
    # header format: f_4045
    if len(components) == 2 and len(components[1]) == 4:
        components.append(components[1][-2:])
        components[1] = components[1][:2]
    if len(components[1:]) == 2:
        components[1] = str(int(components[1]))
        components[2] = str(int(components[2]))
    age_range = "-".join(components[1:])
    age_range = age_range.replace("plus", "+")
    return gender, age_range


def _get_min_and_max_age(age_range: str) -> tuple[int | None, int | None]:
    if age_range == "all" or age_range == "unknown":
        return None, None
    ages = age_range.split("-")
    if len(ages) == 2:
        # Format: 0-5
        min_age, max_age = int(ages[0]), int(ages[1])
    else:
        # Format: 80+
        min_age = int(age_range.replace("+", ""))
        max_age = None
    return min_age, max_age


def _check_missing_levels(missing_levels: list[int]) -> list[int]:
    expected_missing_levels = [i for i in range(5 - len(missing_levels), 5)]
    if missing_levels == expected_missing_levels:
        return []
    return missing_levels


def _select_latest_resource(adm_resources: list[Resource]) -> list[Resource]:
    adm_names = [adm_resource["name"] for adm_resource in adm_resources]
    year_matches = [_get_resource_year(name) for name in adm_names]
    year_matches = [int(y) for y in year_matches]
    max_index = year_matches.index(max(year_matches))
    if max_index == -1:
        return adm_resources
    adm_resources = [adm_resources[max_index]]
    return adm_resources


def _get_resource_year(resource_name: str) -> int:
    pattern = "(?<!\\d)2\\d{3}(?!\\d)"
    year_matches = re.findall(pattern, resource_name, re.IGNORECASE)
    if len(year_matches) == 0:
        return -1
    return int(year_matches[0])
