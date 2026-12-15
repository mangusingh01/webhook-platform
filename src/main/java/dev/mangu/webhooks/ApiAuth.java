package dev.mangu.webhooks;

import java.io.IOException;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import jakarta.servlet.*;
import jakarta.servlet.http.*;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

@Component
public class ApiAuth extends OncePerRequestFilter {
    private final Settings cfg;
    public ApiAuth(Settings cfg) { this.cfg=cfg; }
    @Override protected void doFilterInternal(HttpServletRequest request,HttpServletResponse response,FilterChain chain) throws ServletException,IOException {
        if (request.getRequestURI().startsWith("/v1/")) {
            String key=request.getHeader("X-Api-Key");
            if (key==null || !MessageDigest.isEqual(key.getBytes(StandardCharsets.UTF_8),cfg.adminKey.getBytes(StandardCharsets.UTF_8))) {
                response.sendError(401); return;
            }
            if (request.getContentLengthLong()>65536) { response.sendError(413); return; }
        }
        if (request.getRequestURI().startsWith("/v1/") && "POST".equals(request.getMethod())) {
            byte[] body=request.getInputStream().readNBytes(65537);
            if (body.length>65536) { response.sendError(413); return; }
            var buffered=new ByteArrayInputStream(body);
            request=new HttpServletRequestWrapper(request) {
                @Override public ServletInputStream getInputStream() {
                    return new ServletInputStream() {
                        @Override public int read() { return buffered.read(); }
                        @Override public boolean isFinished() { return buffered.available()==0; }
                        @Override public boolean isReady() { return true; }
                        @Override public void setReadListener(ReadListener listener) { throw new UnsupportedOperationException(); }
                    };
                }
            };
        }
        chain.doFilter(request,response);
    }
}
