import subprocess
import os
import sys
import shutil

def generate_wheel(project_dir: str, wheel_output_dir: str, ensure_tools: bool = True) -> list:
    """
    Generate a wheel for the project using python -m build in a writable temporary directory.
    
    Args:
        project_dir (str): Path to the project directory containing setup.py
        wheel_output_dir (str): Directory to store the generated wheel
        ensure_tools (bool): Whether to install build tools
        
    Returns:
        list: Paths to generated wheel files
    """
    try:
        # Ensure build tools are installed
        if ensure_tools:
            subprocess.check_call([
                sys.executable, '-m', 'pip', 'install', '--force-reinstall',
                'build', 'wheel', 'setuptools>=65.0.0', 'packaging>=23.2,<24.3'
            ])
        
        # Create temporary directories
        temp_project_dir = "/local_disk0/tmp/dquest_build/project"
        temp_dist_dir = "/local_disk0/tmp/dquest_build/dist_temp"
        os.makedirs(temp_project_dir, exist_ok=True)
        os.makedirs(temp_dist_dir, exist_ok=True)
        os.chmod(temp_project_dir, 0o777)
        os.chmod(temp_dist_dir, 0o777)
        
        # Copy project files to temporary directory
        shutil.copytree(
            project_dir, temp_project_dir,
            dirs_exist_ok=True,
            ignore=shutil.ignore_patterns('build', 'dquest_pkg.egg-info', 'dist', 'Check_package.ipynb', 'whl_file_generation.py', '(Clone) dq_rule_config.py')
        )
        
        # Change to temporary project directory
        original_dir = os.getcwd()
        os.chdir(temp_project_dir)
        
        # Build wheel using python -m build
        subprocess.check_call([
            sys.executable, '-m', 'build', '--wheel', '--outdir', temp_dist_dir
        ])
        
        # Move wheel to output directory (Volume)
        os.makedirs(wheel_output_dir, exist_ok=True)
        os.chmod(wheel_output_dir, 0o777)
        wheel_files = []
        for file in os.listdir(temp_dist_dir):
            if file.endswith('.whl'):
                src_path = os.path.join(temp_dist_dir, file)
                dst_path = os.path.join(wheel_output_dir, file)
                shutil.move(src_path, dst_path)
                wheel_files.append(dst_path)
        
        # Clean up
        os.chdir(original_dir)
        shutil.rmtree(temp_project_dir, ignore_errors=True)
        shutil.rmtree(temp_dist_dir, ignore_errors=True)
        
        return wheel_files
    
    except Exception as e:
        raise Exception(f"Failed to generate wheel: {str(e)}")