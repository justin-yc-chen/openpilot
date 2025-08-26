#include "system/camerad/cameras/camera_common.h"
#include "common/swaglog.h"

// DriveWorks
#include <dw/core/base/Context.h>
#include <dw/sensors/Sensors.h>
#include <dw/sensors/camera/Camera.h>
#include <dw/image/Image.h>

// NvSci
#include <nvscibuf.h>

// OpenCL
#define CL_USE_DEPRECATED_OPENCL_1_2_APIS
#include <CL/cl.h>


void camerad_thread() {
  LOGD("camerad for nvidia started");

  // 1. Initialize DriveWorks context
  dwContextHandle_t context = DW_NULL_HANDLE;
  dwInitialize(&context, DW_VERSION, nullptr);
  if (context == DW_NULL_HANDLE) {
    LOGE("Cannot initialize DriveWorks context");
    return;
  }

  // 2. Initialize SAL
  dwSALHandle_t sal = DW_NULL_HANDLE;
  dwSAL_initialize(&sal, context);

  // 3. Create camera sensor
  dwSensorHandle_t camera_sensor = DW_NULL_HANDLE;
  dwSensorParams params = {};
  params.protocol = "camera.gmsl";
  params.parameters = "camera-group=a,camera-index=0"; // example parameters
  dwSAL_createSensor(&camera_sensor, params, sal);
  if (camera_sensor == DW_NULL_HANDLE) {
    LOGE("Cannot create camera sensor");
    dwSAL_release(sal);
    dwRelease(context);
    return;
  }

  // 4. Start the sensor
  dwSensor_start(camera_sensor);

  // 5. Create OpenCL context
  cl_platform_id platform_id = NULL;
  cl_uint num_platforms;
  clGetPlatformIDs(1, &platform_id, &num_platforms);
  cl_device_id device_id = NULL;
  cl_uint num_devices;
  clGetDeviceIDs(platform_id, CL_DEVICE_TYPE_GPU, 1, &device_id, &num_devices);
  cl_context cl_ctx = clCreateContext(NULL, 1, &device_id, NULL, NULL, NULL);

  // 6. Create VisionIpcServer
  VisionIpcServer v("camerad", device_id, cl_ctx);
  v.start_listener();

  // Get image properties to create buffers
  dwImageProperties cam_img_props;
  dwSensorCamera_getImageProperties(&cam_img_props, DW_CAMERA_OUTPUT_NATIVE_PROCESSED, camera_sensor);

  // Create buffers
  // TODO: need to figure out the correct stream type. Assuming ROAD for now.
  v.create_buffers(VISION_STREAM_ROAD, VIPC_BUFFER_COUNT, cam_img_props.width, cam_img_props.height);


  // 7. Main loop
  while (true) { // TODO: add exit condition
    // 8. Read camera frame
    dwCameraFrameHandle_t frame_handle;
    dwStatus status = dwSensorCamera_readFrame(&frame_handle, 1000000, camera_sensor); // 1s timeout

    if (status == DW_TIME_OUT) {
      LOGW("camera read timeout");
      continue;
    }
    if (status != DW_SUCCESS) {
      LOGE("Error reading camera frame: %d", status);
      break;
    }

    // 9. Get NvMedia image from frame
    dwImageHandle_t image_handle;
    dwSensorCamera_getImage(&image_handle, DW_CAMERA_OUTPUT_NATIVE_PROCESSED, frame_handle);
    dwImageNvMedia *nvmedia_image;
    dwImage_getNvMedia(&nvmedia_image, image_handle);

    // 10. Get CPU pointer from NvSciBufObj
    void *cpu_ptr = nullptr;
    NvSciBufObjGetCpuPtr(nvmedia_image->imgBuf, &cpu_ptr);

    if (cpu_ptr) {
        // 11. Get VisionBuf
        VisionBuf *buf = v.get_buffer(VISION_STREAM_ROAD);

        // 12. Copy data
        // TODO: This assumes the buffer is contiguous. I need to check the image format and planes.
        // For now, let's assume a simple copy of the whole buffer.
        memcpy(buf->addr, cpu_ptr, buf->len);


        // 13. Publish to visionipc
        VisionIpcBufExtra extra = {};
        dwTime_t timestamp;
        dwSensorCamera_getTimestamp(&timestamp, frame_handle);
        dwImageMetaData meta_data;
        dwImage_getMetaData(&meta_data, image_handle);

        extra.frame_id = meta_data.frameSequenceNumber;
        extra.timestamp_sof = timestamp;
        extra.timestamp_eof = timestamp; // TODO: get a better eof
        v.send(buf, &extra);
    }


    // 14. Return frame
    dwSensorCamera_returnFrame(&frame_handle);
  }

  // 15. Stop and release
  dwSensor_stop(camera_sensor);
  dwSAL_releaseSensor(&camera_sensor);
  dwSAL_release(sal);
  dwRelease(context);
  clReleaseContext(cl_ctx);
}
