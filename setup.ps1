# Setup script for rcs_snowflake_export
# Creates a virtual environment and installs dependencies.
# Usage: .\setup.ps1

$ErrorActionPreference = "Stop"
$VenvDir = ".venv"

Write-Host "Creating virtual environment in '$VenvDir'..." -ForegroundColor Cyan
python -m venv $VenvDir

Write-Host "Activating virtual environment..." -ForegroundColor Cyan
& "$VenvDir\Scripts\Activate.ps1"

Write-Host "Upgrading pip..." -ForegroundColor Cyan
python -m pip install --upgrade pip

Write-Host "Installing requirements..." -ForegroundColor Cyan
pip install -r requirements.txt

Write-Host ""
Write-Host "Setup complete." -ForegroundColor Green
Write-Host "To activate the environment in future sessions run:" -ForegroundColor Yellow
Write-Host "  .\.venv\Scripts\Activate.ps1" -ForegroundColor White
Write-Host ""
Write-Host "To test your Snowflake connection:" -ForegroundColor Yellow
Write-Host "  python run_snowflake_export.py --test-connection" -ForegroundColor White
Write-Host ""
Write-Host "To export monthly predictions:" -ForegroundColor Yellow
Write-Host "  python run_snowflake_export.py --monthly results\predictions.csv" -ForegroundColor White
