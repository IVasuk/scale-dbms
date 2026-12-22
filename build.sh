#!/bin/bash
# Останавливать скрипт при любой ошибке
set -e

# Имя Debian-пакета (для apt/dpkg)
DEB_NAME="scale-dbms"

TARGET_DIR="debian-package/usr/lib/python3/dist-packages"
CONTROL_FILE="debian-package/DEBIAN/control"

echo "=== 1. Инкремент версии пакета ==="
if [ -f "$CONTROL_FILE" ]; then
    # Извлекаем текущую версию из файла control
    CURRENT_VERSION=$(grep -i "^Version:" "$CONTROL_FILE" | awk '{print $2}')
    
    # Разбиваем версию на мажорную, минорную и патч (например: 1 . 0 . 5)
    BASE_VERSION=$(echo "$CURRENT_VERSION" | awk -F. '{print $1"."$2}')
    PATCH_VERSION=$(echo "$CURRENT_VERSION" | awk -F. '{print $3}')
    
    # Увеличиваем патч-версию на 1
    NEW_PATCH=$((PATCH_VERSION + 1))
    NEW_VERSION="${BASE_VERSION}.${NEW_PATCH}"
    
    # Перезаписываем версию в файле control
    sed -i "s/^Version:.*/Version: ${NEW_VERSION}/I" "$CONTROL_FILE"
    echo "Версия успешно обновлена: $CURRENT_VERSION -> $NEW_VERSION"
else
    echo "Ошибка: Файл $CONTROL_FILE не найден!"
    exit 1
fi

echo "=== 2. Очистка старой сборки ==="
rm -rf "$TARGET_DIR"/*
mkdir -p "$TARGET_DIR"

echo "=== 3. Копирование файлов проекта ==="
cp -r src/* "$TARGET_DIR/"
cp requirements.txt "$TARGET_DIR/"

echo "=== 4. Проверка прав на системные скрипты ==="
chmod +x debian-package/DEBIAN/config
chmod +x debian-package/DEBIAN/postinst

echo "=== 5. Сборка .deb пакета ==="
# Собираем пакет, используя в имени файла актуальную новую версию
dpkg-deb --root-owner-group --build debian-package "${DEB_NAME}_${NEW_VERSION}_all.deb"

echo "=== Успех! Пакет ${DEB_NAME}_${NEW_VERSION}_all.deb собран ==="

