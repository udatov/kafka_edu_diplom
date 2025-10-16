import json
import logging
import os


def write_to_json_file(filename, data):
    """
    Дописывает объект данных в JSON-файл, который содержит список объектов.
    """
    records = []
    if os.path.exists(filename) and os.path.getsize(filename) > 0:
        try:
            with open(filename, 'r', encoding='utf-8') as f:
                records = json.load(f)
        except json.JSONDecodeError:
            logging.warning(f"Файл {filename} поврежден или имеет неверный формат JSON. Будет начат новый файл.")
            records = []
        except Exception as e:
            logging.error(f"ОШИБКА: При чтении файла {filename} произошла ошибка: {e}")
            records = []

    records.append(data)

    try:
        with open(filename, 'w', encoding='utf-8') as f:
            json.dump(records, f, ensure_ascii=False, indent=4)
        logging.info(f"FILE: Данные успешно записаны в файл '{filename}'.")
    except IOError as e:
        logging.error(f"FILE_ERROR: Не удалось записать данные в файл '{filename}'. Ошибка: {e}")
    except Exception as e:
        logging.error(f"ОШИБКА: При записи файла {filename} произошла непредвиденная ошибка: {e}")
