use std::ffi::CString;
use std::ptr;
use tempfile::tempdir;
use zerotrack_c::*;

#[test]
fn c_abi_full_lifecycle_roundtrip() {
    let tmp = tempdir().unwrap();
    let root = CString::new(tmp.path().to_str().unwrap()).unwrap();
    let tag = CString::new("main").unwrap();
    let app = CString::new("c-abi-test").unwrap();
    let url = CString::new("https://ingest.example.com/v1/ingest").unwrap();
    let key = [0x42u8; 32];

    let mut handle: *mut ZtHandle = ptr::null_mut();
    unsafe {
        assert_eq!(
            zt_open(
                root.as_ptr(),
                tag.as_ptr(),
                app.as_ptr(),
                url.as_ptr(),
                1,
                key.as_ptr(),
                key.len(),
                ptr::null(),
                &mut handle,
            ),
            ZT_OK
        );
        assert!(!handle.is_null());

        let uid = CString::new("u_c_abi").unwrap();
        assert_eq!(zt_set_user_id(handle, uid.as_ptr()), ZT_OK);

        let tbl = CString::new("login").unwrap();
        let payload = b"{\"ok\":1}";
        let mut seq = 0u64;
        assert_eq!(
            zt_track(handle, tbl.as_ptr(), 0, payload.as_ptr(), payload.len(), &mut seq),
            ZT_OK
        );
        assert_eq!(seq, 1);

        assert_eq!(zt_flush(handle), ZT_OK);

        let mut dir = ZtDirective::default();
        assert_eq!(zt_next_directive(handle, &mut dir), ZT_OK);
        assert_eq!(dir.kind, ZT_DIR_SEND_BATCH);
        assert!(dir.body_len > 64);

        let digest = dir.batch_digest;
        let lease_gen = dir.lease_gen;
        zt_free_directive(&mut dir);

        assert_eq!(
            zt_report_committed(handle, lease_gen, digest.as_ptr(), 1_795_685_400_000, ptr::null(), 0, 15),
            ZT_OK
        );

        let mut dir2 = ZtDirective::default();
        assert_eq!(zt_next_directive(handle, &mut dir2), ZT_OK);
        assert_eq!(dir2.kind, ZT_DIR_IDLE);
        zt_free_directive(&mut dir2);

        zt_close(handle);
    }
}
